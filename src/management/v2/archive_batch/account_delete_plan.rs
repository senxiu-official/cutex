//! The confirmed account cleanup scope and sequential page admission.
use super::*;
use serde::{Deserialize, Serialize};
use std::{fs::OpenOptions, path::Path};

pub(super) const PAGE_SIZE: usize = 100;
const DIRECTORY: &str = "runtime/management-v2/account-delete-plans";

#[derive(Serialize, Deserialize)]
struct Plan {
    profile_id: String,
    token: String,
    items: Vec<Item>,
    next_page: usize,
    running_request: Option<String>,
    failed: bool,
}

impl Plan {
    fn page_count(&self) -> usize {
        self.items.len().div_ceil(PAGE_SIZE).max(1)
    }

    fn admit(&mut self, incoming: &Batch, page: usize) -> Result<(), UserInputExecutionError> {
        if self.profile_id != incoming.profile_id.as_deref().unwrap_or_default()
            || self.token != incoming.delete_plan_token.as_deref().unwrap_or_default()
            || self.next_page != page
            || page >= self.page_count()
            || self.running_request.is_some()
        {
            return Err(plan_changed(
                "delete plan is stale or busy; review the remaining account members",
            ));
        }
        let start = page * PAGE_SIZE;
        let end = (start + PAGE_SIZE).min(self.items.len());
        if self.items[start..end] != incoming.items {
            return Err(plan_changed(
                "page members or revisions do not match the confirmed account plan",
            ));
        }
        self.running_request = Some(incoming.request_id.clone());
        Ok(())
    }

    fn settle(&mut self, request: &str, success: bool) -> anyhow::Result<bool> {
        anyhow::ensure!(
            self.running_request.as_deref() == Some(request),
            "account delete page ownership changed"
        );
        self.running_request = None;
        self.failed |= !success;
        self.next_page += 1;
        Ok(!self.failed && self.next_page == self.page_count())
    }
}

pub(super) fn token_for(profile_id: &str, plan_id: &str, items: &[Item]) -> anyhow::Result<String> {
    use sha2::Digest;
    Ok(format!(
        "{:x}",
        sha2::Sha256::digest(serde_json::to_vec(&(profile_id, plan_id, items))?)
    ))
}

fn with_plan<T>(
    id: &str,
    operation: impl FnOnce(&Path) -> Result<T, UserInputExecutionError>,
) -> Result<T, UserInputExecutionError> {
    let dir = crate::config::paths::config_dir()
        .map_err(|_| unavailable())?
        .join(DIRECTORY);
    std::fs::create_dir_all(&dir).map_err(|_| unavailable())?;
    let lock = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(dir.join(format!("{id}.lock")))
        .map_err(|_| unavailable())?;
    lock.lock().map_err(|_| unavailable())?;
    operation(&dir.join(format!("{id}.json")))
}

fn load(path: &Path) -> Result<Option<Plan>, UserInputExecutionError> {
    crate::config::text::read_optional_text(path)
        .map_err(|_| unavailable())?
        .map(|text| serde_json::from_str(&text).map_err(|_| unavailable()))
        .transpose()
}

fn save(path: &Path, plan: &Plan) -> Result<(), UserInputExecutionError> {
    crate::config::atomic::write_private_pretty_json_atomic(
        path,
        plan,
        "confirmed account delete plan",
    )
    .map_err(|_| unavailable())
}

pub(super) fn execute(
    receipts: &RequestIdempotencyRepository,
    batch: &Batch,
    profile: &str,
    events: &EventRepository,
    context: ManagementRequestContext,
) -> Result<Value, UserInputExecutionError> {
    let id = batch
        .delete_plan_id
        .as_deref()
        .expect("validated account plan");
    let token = batch
        .delete_plan_token
        .as_deref()
        .expect("validated account token");
    let page = batch.page.expect("validated account page") as usize;
    // Snapshot the full plan outside its short file lock. Admission then
    // binds every later page to the stored list and claim.
    let initial = if page == 0 {
        let current = preview(profile, context)?;
        if let Some(code) = current.account_blocker {
            return Err(failure(
                code,
                "change the default account before deleting",
                false,
            ));
        }
        Some(Plan {
            profile_id: profile.into(),
            token: current.token(id)?,
            items: current.items,
            next_page: 0,
            running_request: None,
            failed: false,
        })
    } else {
        None
    };
    let page_count = with_plan(id, |path| {
        let mut plan = load(path)?
            .or(initial)
            .ok_or_else(|| plan_changed("confirm and submit the first page before continuing"))?;
        plan.admit(batch, page)?;
        save(path, &plan)?;
        Ok(plan.page_count())
    })?;

    let principal = HumanManagementPrincipal::authenticated();
    let items: Vec<_> = batch
        .items
        .iter()
        .map(|item| {
            execute_item(
                receipts,
                batch,
                item,
                |id| resource(id, events, context),
                |session, request| {
                    let row = review_member(profile, item)?;
                    if let Some(code) = busy_reason(&row, context).map_err(|_| unavailable())? {
                        return Err(failure(
                            code,
                            "agent is running or its idle state is unavailable",
                            true,
                        ));
                    }
                    session_delete::dispatch(
                        events,
                        context.delete_session,
                        Some(&principal),
                        &item.session_id,
                        session,
                        request,
                        &|| unreachable!("account cleanup never interrupts a turn"),
                    )
                },
            )
        })
        .collect();
    let all_deleted = items.iter().all(|item| item["result"]["deleted"] == true);
    let last = with_plan(id, |path| {
        let mut plan = load(path)?.ok_or_else(unavailable)?;
        let last = plan
            .settle(&batch.request_id, all_deleted)
            .map_err(|_| unavailable())?;
        save(path, &plan)?;
        Ok(last)
    })
    .map_err(|mut error| {
        error.outcome_unknown = true;
        error
    })?;
    let profile_delete = if last {
        match crate::profiles::lifecycle::delete_profile_by_id(profile) {
            Ok(outcome) => {
                json!({"status":200,"result":crate::management::v2::profiles_api::delete_receipt(outcome)})
            }
            Err(error) => super::super::profile_delete::profile_error(profile, error),
        }
    } else if !all_deleted || page + 1 == page_count {
        json!({"status":409,"error":{"code":"archive_profile_cleanup_incomplete","message":"one or more members could not be deleted; the account was kept","retryable":false,"details":{"retryAction":"refreshAndRetry"}}})
    } else {
        Value::Null
    };
    Ok(
        json!({"contractVersion":2,"requestId":batch.request_id,"profileId":profile,"action":"delete",
        "deletePlanId":id,"page":page,"pageCount":page_count,"items":items,"profileDelete":profile_delete,
        "nextPage":(page + 1 < page_count).then_some(page + 1),"deletePlanToken":token}),
    )
}

fn plan_changed(message: &str) -> UserInputExecutionError {
    session_delete::deletion_retry_after_refresh(failure(
        "account_delete_plan_changed",
        message,
        false,
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reviewed_plan_requires_exact_pages_and_keeps_account_on_failure() {
        let id = "aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee";
        let items: Vec<_> = (0..101)
            .map(|index| Item {
                session_id: format!("cutex.{index}"),
                expected_revision: 1,
            })
            .collect();
        let token = token_for("profile", id, &items).unwrap();
        let page = |page, request, items: Vec<Item>| {
            parse(&serde_json::to_vec(&json!({"action":"delete","profileId":"profile","requestId":request,
                "deletePlanId":id,"deletePlanToken":token,"confirmation":"DELETE ACCOUNT AND AGENTS","page":page,"items":items})).unwrap()).unwrap()
        };
        let make = || Plan {
            profile_id: "profile".into(),
            token: token.clone(),
            items: items.clone(),
            next_page: 0,
            running_request: None,
            failed: false,
        };
        let first = page(0, "first", items[..100].to_vec());
        let last = page(1, "last", items[100..].to_vec());
        let mut plan = make();
        assert!(plan.admit(&last, 1).is_err());
        assert!(
            plan.admit(&page(0, "wrong", items[1..101].to_vec()), 0)
                .is_err()
        );
        plan.admit(&first, 0).unwrap();
        assert!(plan.admit(&first, 0).is_err());
        assert!(!plan.settle("first", true).unwrap());
        plan.admit(&last, 1).unwrap();
        assert!(!plan.settle("last", false).unwrap());
        assert!(plan.admit(&last, 1).is_err());
        let mut plan = make();
        plan.admit(&first, 0).unwrap();
        assert!(!plan.settle("first", false).unwrap());
        plan.admit(&last, 1).unwrap();
        assert!(!plan.settle("last", true).unwrap());
        let mut plan = make();
        plan.admit(&first, 0).unwrap();
        assert!(!plan.settle("first", true).unwrap());
        plan.admit(&last, 1).unwrap();
        assert!(plan.settle("last", true).unwrap());
    }
}
