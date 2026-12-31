//! Resolve an ask in one host/project. The reader supplies only canonical,
//! project-authorized rows from the agenda projection.
use anyhow::Result;
use std::collections::HashSet;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum Parent {
    Root,
    Verified(String),
    Unknown,
}

pub(super) struct Node {
    /// Some(None) is an explicit decision to keep this branch unassigned.
    pub choice: Option<Option<String>>,
    pub follow_up: Option<String>,
    pub parent: Parent,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Membership {
    Bound { agenda: String, selected_at: String },
    Unbound,
    Unverified,
}

pub(super) fn resolve(
    ask: &str,
    mut get: impl FnMut(&str) -> Result<Option<Node>>,
) -> Result<Membership> {
    let mut seen = HashSet::new();
    let mut current = ask.to_owned();
    while seen.insert(current.clone()) {
        let Some(node) = get(&current)? else {
            return Ok(Membership::Unverified);
        };
        if let Some(choice) = node.choice {
            return Ok(match choice {
                Some(agenda) => Membership::Bound {
                    agenda,
                    selected_at: current,
                },
                None => Membership::Unbound,
            });
        }
        if let Some(prior) = node.follow_up {
            current = prior;
            continue;
        }
        match node.parent {
            Parent::Verified(parent) => current = parent,
            Parent::Root => return Ok(Membership::Unbound),
            Parent::Unknown => return Ok(Membership::Unverified),
        }
    }
    Ok(Membership::Unverified)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn follow_up_and_explicit_none_precede_a_verified_parent() {
        for prior in [Some(Some("other")), Some(None), None] {
            let resolved = resolve("child", |id| {
                Ok(match id {
                    "child" => Some(Node {
                        choice: None,
                        follow_up: Some("prior".into()),
                        parent: Parent::Verified("root".into()),
                    }),
                    "prior" => Some(Node {
                        choice: prior.map(|x| x.map(str::to_owned)),
                        follow_up: None,
                        parent: Parent::Root,
                    }),
                    "root" => panic!("follow-up already determined membership"),
                    _ => None,
                })
            })
            .unwrap();
            assert_eq!(
                resolved,
                if prior == Some(Some("other")) {
                    Membership::Bound {
                        agenda: "other".into(),
                        selected_at: "prior".into(),
                    }
                } else {
                    Membership::Unbound
                }
            );
        }
    }
    #[test]
    fn missing_cross_scope_and_cyclic_edges_remain_unknown() {
        for next in ["outside", "child"] {
            let result = resolve("child", |id| {
                Ok((id == "child").then(|| Node {
                    choice: None,
                    follow_up: None,
                    parent: Parent::Verified(next.into()),
                }))
            })
            .unwrap();
            assert_eq!(result, Membership::Unverified);
        }
        assert_eq!(
            resolve("legacy", |_| Ok(Some(Node {
                choice: None,
                follow_up: None,
                parent: Parent::Unknown
            })))
            .unwrap(),
            Membership::Unverified
        );
    }
}
