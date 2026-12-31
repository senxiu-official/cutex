use super::*;

#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq)]
pub(super) struct Choice {
    pub id: String,
    pub file: String,
    pub head: String,
    pub target: Option<String>,
    pub forget: bool,
}

#[derive(Serialize, Deserialize)]
struct Intent {
    choice: Choice,
    members: Vec<String>,
    stamp: Option<String>,
    date: Option<String>,
    original: String,
    #[serde(default)]
    protect: bool,
}

fn allowed(source: &str) -> bool {
    // Only the explicit owner operation may undo an observed, unattributed
    // head. Review selection requires verified execution evidence.
    matches!(
        source,
        "management" | "verified" | "restore" | "candidate" | "external"
    )
}

impl History {
    fn version(&self, row: &rusqlite::Row<'_>) -> rusqlite::Result<Value> {
        let id: String = row.get(1)?;
        let source: String = row.get(4)?;
        let current: bool = row.get(8)?;
        let redacted: bool = row.get(7)?;
        let blocked: bool = row.get(9)?;
        let reason = if redacted {
            Some("memory_redacted")
        } else if !current {
            Some("later_write")
        } else if blocked {
            Some("in_flight")
        } else if !allowed(&source) {
            Some("unverified")
        } else {
            None
        };
        let author: Option<String> = row.get(6)?;
        Ok(
            json!({"versionId":id,"file":row.get::<_,String>(2)?,"operation":row.get::<_,String>(3)?,
            "source":source,"createdAt":row.get::<_,String>(5)?,"author":author.and_then(|s|serde_json::from_str::<Value>(&s).ok()),
            "current":current,"reason":reason,"redacted":redacted,"canUndo":reason.is_none(),"canForget":current && !redacted && !blocked,
            "turnReverted":row.get::<_,bool>(10)?}),
        )
    }
    const PROJECTION:&'static str="SELECT v.seq,v.id,v.file,v.operation,v.source,v.created,v.author,v.redacted,
      NOT EXISTS(SELECT 1 FROM memory_versions n WHERE n.project=v.project AND n.file=v.file AND n.seq>v.seq),
      EXISTS(SELECT 1 FROM memory_calls c WHERE c.project=v.project AND c.file=v.file AND c.done=0),v.retired,v.prev
      FROM memory_versions v WHERE v.project=?1";
    fn list(&self, file: Option<&str>, before: i64, limit: usize) -> Result<Value> {
        if let Some(name) = file {
            topic(name)?;
        }
        ensure!((1..=100).contains(&limit) && before > 0, "invalid_request");
        let sql = if file.is_some() { " AND v.file=?4" } else { "" };
        let mut query = self.db.prepare(&format!(
            "{} AND v.seq<?2 {} ORDER BY v.seq DESC LIMIT ?3",
            Self::PROJECTION,
            sql
        ))?;
        let mut rows = if let Some(file) = file {
            query.query(params![self.key, before, i64::try_from(limit + 1)?, file])?
        } else {
            query.query(params![self.key, before, i64::try_from(limit + 1)?])?
        };
        let mut items = Vec::new();
        let mut next = None;
        let mut last = before;
        while let Some(row) = rows.next()? {
            if items.len() == limit {
                next = Some(last.to_string());
                break;
            }
            last = row.get(0)?;
            items.push(self.version(row)?);
        }
        Ok(json!({"items":items,"nextCursor":next,"pendingRewinds":self.unsettled()?}))
    }
    fn detail(&self, id: &str) -> Result<Value> {
        let (v, prev): (Value, Option<String>) = self
            .db
            .query_row(
                &format!("{} AND v.id=?2", Self::PROJECTION),
                params![self.key, id],
                |row| Ok((self.version(row)?, row.get(11)?)),
            )
            .optional()?
            .context("memory_version_not_found")?;
        ensure!(v["redacted"] != true, "memory_redacted");
        let before = if v["operation"] == "create" {
            None
        } else {
            self.body(prev.as_deref())?
        };
        Ok(json!({"version":v,"before":before,"after":self.body(Some(id))?}))
    }
    pub(super) fn replay(&self, action: &str, request: &str) -> Result<Option<Value>> {
        let prior: Option<(String, Option<String>)> = self
            .db
            .query_row(
                "SELECT request,result FROM memory_actions WHERE project=? AND action=?",
                params![self.key, action],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        if let Some((saved, result)) = prior {
            ensure!(saved == request, "memory_action_conflict");
            return result.map(|r| Ok(serde_json::from_str(&r)?)).transpose();
        }
        Ok(None)
    }
    pub(super) fn run(
        &self,
        store: &MemoryStore,
        action: &str,
        request: &str,
        choices: &[Choice],
        members: &[String],
    ) -> Result<Value> {
        if let Some(result) = self.replay(action, request)? {
            return Ok(result);
        }
        ensure!(!self.rewinding()?, "memory_rewind_busy");
        self.db.execute(
            "INSERT OR IGNORE INTO memory_actions(project,action,request) VALUES(?,?,?)",
            params![self.key, action, request],
        )?;
        let mut items = Vec::new();
        let mut changed = false;
        let mut pending = false;
        for c in choices {
            let step = format!("step:{action}:{}", c.id);
            let result = if let Some(done) = self.replay(&step, request)? {
                done
            } else {
                match self.apply(store, c, &step, request, members, None) {
                    Ok(item) => item,
                    Err(err) => {
                        if self.db.query_row("SELECT EXISTS(SELECT 1 FROM memory_plans WHERE project=? AND action=?)",params![self.key,step],|r|r.get::<_,bool>(0))? {
                            // Until publication and cleanup are accounted for, do not
                            // scan a half-written directory or cache a terminal receipt.
                            pending = true;
                            json!({"id":c.id,"file":c.file,"status":"pending","reason":"memory_restore_pending"})
                        } else if let Some(done)=self.replay(&step,request)? {
                            done
                        } else {
                            let reason = match err.to_string().as_str() {
                                "memory_conflict" | "in_flight" => "memory_conflict",
                                "unsupported" | "unsafe_memory_link" => "unsupported",
                                _ => "memory_restore_failed",
                            };
                            let item=json!({"id":c.id,"file":c.file,"status":if reason=="memory_conflict" {"conflict"}else{"failed"},"reason":reason});
                            self.db.execute("INSERT INTO memory_actions(project,action,request,result) VALUES(?,?,?,?)
                                ON CONFLICT(project,action) DO UPDATE SET result=excluded.result WHERE result IS NULL",
                                params![self.key,step,request,item.to_string()])?;
                            item
                        }
                    }
                }
            };
            changed |= result["status"] == "applied";
            items.push(result);
        }
        if pending {
            return Ok(
                json!({"items":items,"status":"pending","indexUpdated":false,"notificationsQueued":if changed{members.len()}else{0}}),
            );
        }
        let index_ok = store
            .reconcile_index_locked(false)
            .is_ok_and(|(view, _)| index::is_current(&view));
        let status = if !changed {
            "failed"
        } else if !index_ok || items.iter().any(|v| v["status"] != "applied") {
            "partial"
        } else {
            "applied"
        };
        let result = json!({"items":items,"status":status,"indexUpdated":index_ok,"notificationsQueued":if changed{members.len()}else{0}});
        self.db.execute(
            "UPDATE memory_actions SET result=? WHERE project=? AND action=?",
            params![result.to_string(), self.key, action],
        )?;
        Ok(result)
    }
    pub(super) fn apply(
        &self,
        store: &MemoryStore,
        c: &Choice,
        step: &str,
        request: &str,
        members: &[String],
        observed: Option<&Image>,
    ) -> Result<Value> {
        let name = &c.file;
        let original = self.head(name)?.context("memory_conflict")?;
        ensure!(
            original.id == c.head && !self.pending(name)?,
            "memory_conflict"
        );
        let before = image(store, name)?;
        let expected = if let Some(observed) = observed {
            ensure!(
                before.stamp == observed.stamp && before.hash() == observed.hash(),
                "memory_conflict"
            );
            Head {
                id: original.id,
                stamp: before.stamp.clone(),
                hash: before.hash(),
            }
        } else {
            ensure!(before.matches(Some(&original)), "memory_conflict");
            original
        };
        let target = self.body(c.target.as_deref())?;
        let date: Option<String> = if let Some(id) = &c.target {
            self.db.query_row(
                "SELECT topic_date FROM memory_versions WHERE project=? AND file=? AND id=?",
                params![self.key, name, id],
                |r| r.get(0),
            )?
        } else {
            None
        };
        if observed.is_none() {
            if let Some(text) = target.as_deref() {
                validate_memory_content(text).map_err(|_| anyhow::anyhow!("unsupported"))?;
            }
        }
        let path = store.path(&topic(name)?);
        let token = uid();
        let stage = store.dir().join(format!(".revert-{token}"));
        let mut intent = Intent {
            choice: c.clone(),
            members: members.to_vec(),
            stamp: None,
            date,
            original: before.stamp.clone(),
            protect: observed.is_some(),
        };
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO memory_actions(project,action,request) VALUES(?,?,?)",
            params![self.key, step, request],
        )?;
        tx.execute(
            "INSERT INTO memory_plans(project,review,action,plan) VALUES(?,?,?,?)",
            params![self.key, token, step, serde_json::to_string(&intent)?],
        )?;
        tx.commit()?;
        let result = (|| -> Result<Value> {
            fs::create_dir(&stage)?;
            let new = stage.join("new");
            let saved = stage.join("old");
            if let Some(text) = target.as_deref() {
                let mut out = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&new)?;
                std::io::Write::write_all(&mut out, text.as_bytes())?;
                out.sync_all()?;
                drop(out);
                intent.stamp = Some(read_image(&new, None)?.stamp);
                self.db.execute(
                    "UPDATE memory_plans SET plan=? WHERE project=? AND review=?",
                    params![serde_json::to_string(&intent)?, self.key, token],
                )?;
            }
            if before.bytes.is_some() {
                fs::rename(&path, &saved)?;
                ensure!(
                    read_image(&saved, None)?.matches(Some(&expected)),
                    "memory_conflict"
                );
            }
            if target.is_some() {
                fs::hard_link(&new, &path).map_err(|_| anyhow::anyhow!("memory_conflict"))?;
                fs::remove_file(&new)?;
            }
            self.record(store, step, &intent)
        })();
        self.resolve(store, &token, step, &intent, result.is_ok())?;
        result
    }

    fn record(&self, store: &MemoryStore, step: &str, intent: &Intent) -> Result<Value> {
        let c = &intent.choice;
        let name = &c.file;
        let members = &intent.members;
        let date = &intent.date;
        ensure!(
            self.head(name)?.is_some_and(|h| h.id == c.head),
            "memory_conflict"
        );
        let after = read_image(&store.path(&topic(name)?), date.clone())?;
        ensure!(
            after.stamp == intent.stamp.as_deref().unwrap_or_default()
                && after.bytes.as_deref()
                    == self
                        .body(c.target.as_deref())?
                        .as_deref()
                        .map(str::as_bytes),
            "memory_conflict"
        );
        if let Some(date) = date.as_deref() {
            index::set_topic_date(store.dir(), name, date)?;
        }
        let tx = self.db.unchecked_transaction()?;
        if c.forget {
            tx.execute("UPDATE memory_versions SET body=NULL,hash=NULL,stamp='',redacted=1 WHERE project=? AND file=?",params![self.key,name])?;
        }
        let mut item = json!({"id":c.id,"file":name,"status":"applied","reason":null});
        if intent.protect {
            tx.execute(
                "UPDATE memory_versions SET stamp=? WHERE project=? AND id=? AND hash IS ?",
                params![after.stamp, self.key, c.head, after.hash()],
            )?;
        } else {
            let id = self.append(
                name,
                &after,
                if c.forget { "forget" } else { "restore" },
                None,
                c.target.as_deref(),
            )?;
            if c.forget {
                tx.execute("UPDATE memory_versions SET redacted=1 WHERE id=?", [&id])?;
            }
            item["createdVersionId"] = Value::String(id);
        }
        for member in members {
            tx.execute("INSERT INTO memory_corrections(project,session,message) VALUES(?,?,?)
                    ON CONFLICT(project,session) DO UPDATE SET message=excluded.message,fresh=1,delivered=0",params![self.key,member,format!("memory-index-correction-{}",uid())])?;
        }
        tx.execute("INSERT OR IGNORE INTO memory_actions(project,action,request) VALUES(?,'index-dirty','')",[&self.key])?;
        tx.execute(
            "UPDATE memory_actions SET result=? WHERE project=? AND action=?",
            params![item.to_string(), self.key, step],
        )?;
        tx.commit()?;

        Ok(item)
    }

    // A crash between moving the old file and publishing the replacement must
    // never be observed as an unrelated deletion. Respect later external writes.
    fn resolve(
        &self,
        store: &MemoryStore,
        token: &str,
        step: &str,
        intent: &Intent,
        done: bool,
    ) -> Result<()> {
        ensure!(
            token.len() == 32 && token.bytes().all(|c| c.is_ascii_hexdigit()),
            "invalid stage"
        );
        let stage = store.dir().join(format!(".revert-{token}"));
        if stage.try_exists()? {
            let m = fs::symlink_metadata(&stage)?;
            ensure!(
                m.is_dir() && !project_delete::redirected(&m),
                "unsafe_memory_link"
            );
            let path = store.path(&topic(&intent.choice.file)?);
            let saved = stage.join("old");
            let new = stage.join("new");
            if new.try_exists()? {
                fs::remove_file(&new)?;
            }
            if !done && saved.try_exists()? && path.try_exists()? {
                // Recovery itself may have stopped after relinking the old
                // inode but before dropping the staging link.
                let same = {
                    let old = open_without_following_links(&saved)?;
                    let live = open_without_following_links(&path)?;
                    identity(&old, true)? == identity(&live, true)?
                };
                if same {
                    fs::remove_file(&saved)?;
                }
            }
            let has_old = saved.try_exists()?;
            if !done {
                let now = read_image(&path, None)?;
                if has_old
                    && now.bytes.is_none()
                    && (intent.stamp.is_some()
                        || !read_image(&saved, None)
                            .is_ok_and(|saved| saved.stamp == intent.original))
                {
                    fs::hard_link(&saved, &path)?;
                    fs::remove_file(&saved)?;
                } else if (has_old || intent.stamp.is_some())
                    && now.stamp == intent.stamp.as_deref().unwrap_or_default()
                {
                    if has_old {
                        let head = self.head(&intent.choice.file)?.context("memory_conflict")?;
                        ensure!(
                            if intent.protect {
                                read_image(&saved, None)?.stamp == intent.original
                            } else {
                                read_image(&saved, None)?.matches(Some(&head))
                            },
                            "memory_conflict"
                        );
                    }
                    self.record(store, step, intent)?;
                }
            }
            if saved.try_exists()? {
                ensure!(
                    read_image(&saved, None)?.stamp == intent.original,
                    "memory_conflict"
                );
                fs::remove_file(&saved)?;
            }
            fs::remove_dir(stage)?;
        }
        self.db.execute(
            "DELETE FROM memory_plans WHERE project=? AND review=?",
            params![self.key, token],
        )?;
        Ok(())
    }

    pub(in crate::memory::store) fn recover(store: &MemoryStore) -> Result<()> {
        let Some((home, key)) = Self::location(store)? else {
            return Ok(());
        };
        if !home
            .join("runtime/memory-history/topics.sqlite3")
            .try_exists()?
        {
            return Ok(());
        }
        let h = Self {
            key,
            db: Self::database(&home)?,
        };
        h.reap_stopped(store)?;
        let mut stmt=h.db.prepare("SELECT p.review,p.action,p.plan,a.result IS NOT NULL FROM memory_plans p JOIN memory_actions a USING(project,action) WHERE p.project=?")?;
        let rows = stmt
            .query_map([&h.key], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, bool>(3)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        drop(stmt);
        for (token, step, plan, done) in rows {
            h.resolve(store, &token, &step, &serde_json::from_str(&plan)?, done)?;
        }
        Ok(())
    }
}

pub(crate) fn versions(
    store: &MemoryStore,
    file: Option<&str>,
    before: i64,
    limit: usize,
    id: Option<&str>,
) -> Result<Value> {
    let _guard = store.write_lock()?;
    let h = History::required(store)?;
    store.reconcile_index_locked(false)?;
    if let Some(id) = id {
        h.detail(id)
    } else {
        h.list(file, before, limit)
    }
}
pub(crate) fn change(
    store: &MemoryStore,
    id: &str,
    action: &str,
    forget: bool,
    members: &[String],
) -> Result<Value> {
    let _guard = store.lock_before_recovery()?;
    let h = History::required(store)?;
    let key = format!("owner:{action}");
    let request = format!("{id}:{forget}");
    // Recovery scans the whole project. Neither a broken staging file on
    // another topic nor a later rewind can invalidate a committed receipt.
    if let Some(done) = h.replay(&key, &request)? {
        return Ok(done);
    }
    ensure!(!action.is_empty() && action.len() <= 128, "invalid_request");
    History::recover(store).context("memory_history_unavailable")?;
    ensure!(!h.rewinding()?, "memory_rewind_busy");
    let step = format!("step:{key}:{id}");
    if let Some(item) = h.replay(&step, &request)? {
        let index_ok = store
            .reconcile_index_locked(false)
            .is_ok_and(|(v, _)| index::is_current(&v));
        let changed = item["status"] == "applied";
        let result = json!({"items":[item],"status":if !changed{"failed"}else if index_ok{"applied"}else{"partial"},"indexUpdated":index_ok,"notificationsQueued":if changed{members.len()}else{0}});
        h.db.execute(
            "UPDATE memory_actions SET result=? WHERE project=? AND action=?",
            params![result.to_string(), h.key, key],
        )?;
        return Ok(result);
    }
    // A crash may leave a reservation without a step receipt. A new
    // precondition failure cannot settle that original request.
    let prepare = || -> Result<Choice> {
        let (file, prev, source, redacted): (String, Option<String>, String, bool) =
            h.db.query_row(
                "SELECT file,prev,source,redacted FROM memory_versions WHERE project=? AND id=?",
                params![h.key, id],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
            )
            .optional()?
            .context("memory_version_not_found")?;
        ensure!(
            !redacted && (forget || allowed(&source)),
            "memory_not_selectable"
        );
        let head = h.sync_file(store, &file)?.context("memory_conflict")?;
        ensure!(head.id == id && !h.pending(&file)?, "memory_conflict");
        Ok(Choice {
            id: id.to_owned(),
            file,
            head: id.to_owned(),
            target: if forget { None } else { prev },
            forget,
        })
    };
    let c = match prepare() {
        Ok(c) => c,
        Err(error) => {
            if h.db.query_row(
                "SELECT EXISTS(SELECT 1 FROM memory_actions WHERE project=? AND action=?)",
                params![h.key, key],
                |r| r.get::<_, bool>(0),
            )? {
                anyhow::bail!("memory_history_unavailable")
            }
            return Err(error);
        }
    };
    h.run(store, &key, &request, &[c], members)
}
