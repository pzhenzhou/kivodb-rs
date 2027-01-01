//! One bounded DDL owner retains proposals independently of caller futures.
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use tokio::sync::{mpsc, oneshot, watch};

use super::TableSpec;
use super::contracts::*;
use super::persistence::{self as disk, CURRENT, Limits, Pointer, View};
use crate::common::config::CURRENT_POINTER_BYTES;
use crate::common::identity::{TableHistory, fresh_id};
use crate::common::schema::TableDef;
use crate::object_store::*;

#[derive(Clone, Debug, Default)]
pub struct CatalogCloseReport {
    pub unresolved_operation: Option<String>,
}
#[derive(Clone)]
pub struct Catalog {
    control: Arc<Control>,
}
struct Control {
    sender: Mutex<Option<mpsc::Sender<Command>>>,
    done: watch::Receiver<Option<CatalogCloseReport>>,
}
enum Command {
    #[cfg(test)]
    SetTime(u64),
    Drop {
        name: String,
        options: DropOptions,
        reply: oneshot::Sender<Result<DropReceipt, CatalogError>>,
    },
    ResolveDrop {
        operation: String,
        reply: oneshot::Sender<Result<DropReceipt, CatalogError>>,
    },
    Create {
        spec: Box<TableSpec>,
        options: CreateOptions,
        reply: oneshot::Sender<Result<DdlReceipt, CatalogError>>,
    },
    Open {
        name: String,
        reply: oneshot::Sender<Result<Arc<TableDef>, CatalogError>>,
    },
    Resolve {
        operation: String,
        reply: oneshot::Sender<Result<DdlReceipt, CatalogError>>,
    },
}
struct Pending<P> {
    next: View,
    bytes: ObjectBytes,
    condition: ObjectVersion,
    receipt: DdlReceipt,
    prepared: Option<P>,
    uncertain: bool,
    drop_receipt: Option<DropReceipt>,
    retired: Option<RetiredHistory>,
}
impl<P> Pending<P> {
    fn unknown(&self) -> CatalogError {
        CatalogError::OutcomeUnknown {
            operation: self.receipt.operation_id.clone(),
        }
    }

    fn changes_name(&self, name: &str) -> bool {
        self.retired
            .as_ref()
            .is_some_and(|r| r.definition.name == name)
            || self.receipt.created
                && self
                    .next
                    .definitions
                    .iter()
                    .any(|d| d.identity() == &self.receipt.identity && d.name() == name)
    }
}

enum Stop {
    Fenced,
    Installation(String),
}

struct Owner<O: MetadataObjects, L: TableLifecycle> {
    objects: Arc<O>,
    lifecycle: Arc<L>,
    limits: Limits,
    view: View,
    pending: Option<Pending<L::Prepared>>,
    stopped: Option<Stop>,
    #[cfg(test)]
    time: Option<u64>,
}
impl Catalog {
    pub(crate) async fn start<O: MetadataObjects, L: TableLifecycle>(
        objects: Arc<O>,
        lifecycle: Arc<L>,
        database: &str,
        limits: Limits,
    ) -> Result<Self, CatalogError> {
        let view = disk::fence(objects.as_ref(), database, &limits).await?;
        lifecycle
            .restore_retired(view.snapshot.retired.clone())
            .await?;
        lifecycle
            .check_histories(
                view.definitions
                    .iter()
                    .map(|d| d.identity().clone())
                    .collect(),
            )
            .await?;
        let operation = fresh_id();
        let mut prepared = Vec::new();
        for def in &view.definitions {
            prepared.push((
                def.clone(),
                lifecycle.restore(def.clone(), operation.clone()).await?,
            ));
        }
        // No table activates until every active authority and WAL has validated.
        for (def, token) in &prepared {
            lifecycle
                .activate(
                    token,
                    ActivationProof {
                        operation: operation.clone(),
                        identity: def.identity().clone(),
                        generation: view.pointer.generation,
                        publication: view.pointer.publication.clone(),
                    },
                )
                .await?;
        }
        let (sender, receiver) = mpsc::channel(limits.objects.ddl_queue_capacity);
        let (done, complete) = watch::channel(None);
        let owner = Owner {
            objects,
            lifecycle,
            limits,
            view,
            pending: None,
            stopped: None,
            #[cfg(test)]
            time: None,
        };
        tokio::spawn(async move {
            owner.run(receiver, done).await;
        });
        Ok(Self {
            control: Arc::new(Control {
                sender: Mutex::new(Some(sender)),
                done: complete,
            }),
        })
    }

    #[cfg(test)]
    pub(super) fn set_time(&self, time: u64) {
        self.send(Command::SetTime(time)).unwrap();
    }

    fn send(&self, command: Command) -> Result<(), CatalogError> {
        let sender = self
            .control
            .sender
            .lock()
            .map_err(|_| CatalogError::Closed)?;
        sender
            .as_ref()
            .ok_or(CatalogError::Closed)?
            .try_send(command)
            .map_err(|e| match e {
                mpsc::error::TrySendError::Full(_) => CatalogError::ResourceExhausted,
                mpsc::error::TrySendError::Closed(_) => CatalogError::Closed,
            })
    }

    /// The caller supplies an ID before awaiting. Dropping this observer does
    /// not revoke a queued CREATE. Resolve the same ID; do not invent a retry ID.
    pub async fn create_table(
        &self,
        spec: TableSpec,
        options: CreateOptions,
    ) -> Result<DdlReceipt, CatalogError> {
        if options.operation_id.is_empty() || options.operation_id.len() > 256 {
            return Err(CatalogError::InvalidInput("DDL operation ID length".into()));
        }
        // Bound input before it occupies a service queue slot.
        spec.clone()
            .compile(
                TableHistory {
                    table_id: "validation".into(),
                    history_id: "validation".into(),
                },
                &Default::default(),
            )
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?;
        let (reply, wait) = oneshot::channel();
        let operation = options.operation_id.clone();
        self.send(Command::Create {
            spec: Box::new(spec),
            options,
            reply,
        })?;
        wait.await
            .unwrap_or(Err(CatalogError::OutcomeUnknown { operation }))
    }

    pub async fn drop_table(
        &self,
        name: impl Into<String>,
        options: DropOptions,
    ) -> Result<DropReceipt, CatalogError> {
        let name = name.into().to_ascii_lowercase();
        if name.is_empty()
            || name.len() > 256
            || options.operation_id.is_empty()
            || options.operation_id.len() > 256
        {
            return Err(CatalogError::InvalidInput("DROP name/ID length".into()));
        }
        let operation = options.operation_id.clone();
        let (reply, wait) = oneshot::channel();
        self.send(Command::Drop {
            name,
            options,
            reply,
        })?;
        wait.await
            .unwrap_or(Err(CatalogError::OutcomeUnknown { operation }))
    }

    /// Resolve the original DROP receipt. Unknown resolution retains its exact proposal.
    pub async fn resolve_drop(&self, operation: String) -> Result<DropReceipt, CatalogError> {
        if operation.is_empty() || operation.len() > 256 {
            return Err(CatalogError::InvalidInput("DDL operation ID length".into()));
        }
        let (reply, wait) = oneshot::channel();
        self.send(Command::ResolveDrop {
            operation: operation.clone(),
            reply,
        })?;
        wait.await
            .unwrap_or(Err(CatalogError::OutcomeUnknown { operation }))
    }

    /// Resolve a name from installed Catalog authority. Absence never creates it.
    pub async fn open_table(&self, name: impl Into<String>) -> Result<Arc<TableDef>, CatalogError> {
        let name = name.into();
        if name.is_empty() || name.len() > 256 {
            return Err(CatalogError::InvalidInput("table name length".into()));
        }
        let (reply, wait) = oneshot::channel();
        self.send(Command::Open {
            name: name.to_ascii_lowercase(),
            reply,
        })?;
        wait.await.map_err(|_| CatalogError::Closed)?
    }

    pub async fn resolve_ddl(&self, operation: String) -> Result<DdlReceipt, CatalogError> {
        if operation.is_empty() || operation.len() > 256 {
            return Err(CatalogError::InvalidInput("DDL operation ID length".into()));
        }
        let (reply, wait) = oneshot::channel();
        self.send(Command::Resolve {
            operation: operation.clone(),
            reply,
        })?;
        wait.await
            .unwrap_or(Err(CatalogError::OutcomeUnknown { operation }))
    }

    /// Seal the queue and drain accepted commands. Repeated/dropped waiters do
    /// not abort the owner. Composition closes lifecycle resources afterwards.
    pub async fn close(&self) -> Result<CatalogCloseReport, CatalogError> {
        self.control
            .sender
            .lock()
            .map_err(|_| CatalogError::Closed)?
            .take();
        let mut done = self.control.done.clone();
        loop {
            if let Some(report) = done.borrow_and_update().clone() {
                return Ok(report);
            }
            done.changed().await.map_err(|_| {
                CatalogError::RecoveryRequired("DDL owner ended unexpectedly".into())
            })?;
        }
    }
}
impl<O: MetadataObjects, L: TableLifecycle> Owner<O, L> {
    async fn run(
        mut self,
        mut receiver: mpsc::Receiver<Command>,
        done: watch::Sender<Option<CatalogCloseReport>>,
    ) {
        while let Some(command) = receiver.recv().await {
            match command {
                #[cfg(test)]
                Command::SetTime(time) => self.time = Some(time),
                Command::Drop {
                    name,
                    options,
                    reply,
                } => {
                    let _ = reply.send(self.drop_table(name, options).await);
                }
                Command::ResolveDrop { operation, reply } => {
                    let _ = reply.send(self.resolve_drop(operation).await);
                }
                Command::Create {
                    spec,
                    options,
                    reply,
                } => {
                    let _ = reply.send(self.create(*spec, options).await);
                }
                Command::Open { name, reply } => {
                    let _ = reply.send(if self.stopped.is_some() {
                        Err(CatalogError::Fenced)
                    } else if let Some(pending) =
                        self.pending.as_ref().filter(|p| p.changes_name(&name))
                    {
                        Err(pending.unknown())
                    } else {
                        self.view
                            .definitions
                            .iter()
                            .find(|d| d.name() == name)
                            .cloned()
                            .ok_or(CatalogError::NotFound)
                    });
                }
                Command::Resolve { operation, reply } => {
                    let _ = reply.send(self.resolve(operation).await);
                }
            }
        }
        let report = CatalogCloseReport {
            unresolved_operation: self
                .pending
                .as_ref()
                .map(|p| p.receipt.operation_id.clone()),
        };
        // The current I/O call has ended before pending tokens are released.
        drop(self);
        done.send_replace(Some(report));
    }

    fn now_ms(&self) -> u64 {
        #[cfg(test)]
        if let Some(time) = self.time {
            return time;
        }
        now_ms()
    }

    // A pending reuse owns this ID even if a clock rollback makes its
    // predecessor visible again in the installed snapshot.
    fn installed(&self, operation: &str) -> Option<&disk::Snapshot> {
        if self
            .pending
            .as_ref()
            .is_some_and(|p| p.receipt.operation_id == operation)
        {
            return None;
        }
        Some(&self.view.snapshot)
    }

    fn create_receipt(&self, operation: &str, now: u64) -> Option<&DdlReceipt> {
        self.installed(operation)?
            .receipts
            .iter()
            .find(|r| r.operation_id == operation && r.expires_at_ms > now)
    }

    fn drop_receipt(&self, operation: &str, now: u64) -> Option<&DropReceipt> {
        self.installed(operation)?
            .drops
            .iter()
            .find(|r| r.operation_id == operation && r.expires_at_ms > now)
    }

    fn proposal(&self, generation: u64, now: u64) -> disk::Snapshot {
        let mut snapshot = self.view.snapshot.clone();
        snapshot.generation = generation;
        snapshot.receipts.retain(|r| r.expires_at_ms > now);
        snapshot.drops.retain(|r| r.expires_at_ms > now);
        snapshot
    }

    async fn create(
        &mut self,
        spec: TableSpec,
        options: CreateOptions,
    ) -> Result<DdlReceipt, CatalogError> {
        if self.stopped.is_some() {
            return Err(CatalogError::Fenced);
        }
        let now = self.now_ms();
        if self.drop_receipt(&options.operation_id, now).is_some() {
            return Err(CatalogError::Conflict("DDL ID belongs to DROP".into()));
        }
        let definition = Arc::new(
            spec.compile(
                TableHistory {
                    table_id: fresh_id(),
                    history_id: fresh_id(),
                },
                &self.limits.schema,
            )
            .map_err(|e| CatalogError::InvalidInput(e.to_string()))?,
        );
        let mut request = definition.fingerprint().to_vec();
        request.push(u8::from(options.if_not_exists));
        let hash = digest(&request);
        if let Some(receipt) = self.create_receipt(&options.operation_id, now) {
            return if receipt.request_digest == hash {
                Ok(receipt.clone())
            } else {
                Err(CatalogError::Conflict(
                    "DDL ID reused with another request".into(),
                ))
            };
        }
        if let Some(p) = &self.pending {
            if p.receipt.operation_id != options.operation_id {
                return Err(p.unknown());
            }
            if p.drop_receipt.is_some() || p.receipt.request_digest != hash {
                return Err(CatalogError::Conflict("pending DDL ID reused".into()));
            }
            let receipt = p.receipt.clone();
            self.attempt(self.limits.deadline()).await?;
            return Ok(receipt);
        }
        let existing = self
            .view
            .definitions
            .iter()
            .find(|d| d.name() == definition.name())
            .cloned();
        if existing.is_some() && !options.if_not_exists {
            return Err(CatalogError::Conflict("table already exists".into()));
        }
        let generation = self
            .view
            .pointer
            .generation
            .checked_add(1)
            .ok_or(CatalogError::ResourceExhausted)?;
        let publication = fresh_id();
        let definition = existing.clone().unwrap_or(definition);
        let receipt = DdlReceipt {
            operation_id: options.operation_id.clone(),
            identity: definition.identity().clone(),
            generation,
            publication_id: publication.clone(),
            created: existing.is_none(),
            request_digest: hash,
            expires_at_ms: now
                .checked_add(
                    u64::try_from(self.limits.catalog.receipt_ttl.as_millis())
                        .map_err(|_| CatalogError::ResourceExhausted)?,
                )
                .ok_or(CatalogError::ResourceExhausted)?,
        };
        let mut snapshot = self.proposal(generation, now);
        snapshot.receipts.push(receipt.clone());
        if existing.is_none() {
            snapshot.tables.push(definition.definition());
        }
        // Reject impossible snapshot capacity before preparing a WAL history.
        let snapshot_bytes = disk::encode(&snapshot, self.limits.max())?;
        let definitions = disk::definitions(&snapshot, &self.limits)?;
        let deadline = self.limits.deadline();
        let prepared = if existing.is_none() {
            Some(
                self.lifecycle
                    .prepare(definition, options.operation_id)
                    .await
                    .map_err(before_publication)?,
            )
        } else {
            None
        };
        let snapshot_id = match disk::immutable(
            self.objects.as_ref(),
            disk::key(format!("rust-v1/catalog/snapshots/{publication}.json"))?,
            snapshot_bytes,
            &self.limits,
            deadline,
        )
        .await
        {
            Ok(id) => id,
            Err(e) => {
                if let Some(token) = &prepared {
                    self.lifecycle.abort(token, rejected(&receipt)).await?;
                }
                return Err(before_publication(e));
            }
        };
        let pointer = Pointer {
            format: 1,
            database: self.view.pointer.database.clone(),
            generation,
            publication,
            fence: self.view.pointer.fence.clone(),
            snapshot: snapshot_id,
        };
        let bytes = match disk::encode(&pointer, CURRENT_POINTER_BYTES) {
            Ok(bytes) => bytes,
            Err(error) => {
                if let Some(token) = &prepared {
                    self.lifecycle.abort(token, rejected(&receipt)).await?;
                }
                return Err(error);
            }
        };
        self.pending = Some(Pending {
            next: View {
                pointer,
                version: self.view.version.clone(),
                snapshot,
                definitions,
            },
            bytes,
            condition: self.view.version.clone(),
            receipt: receipt.clone(),
            prepared,
            uncertain: false,
            drop_receipt: None,
            retired: None,
        });
        self.attempt(deadline).await?;
        Ok(receipt)
    }

    async fn drop_table(
        &mut self,
        name: String,
        options: DropOptions,
    ) -> Result<DropReceipt, CatalogError> {
        if self.stopped.is_some() {
            return Err(CatalogError::Fenced);
        }
        let request = disk::encode(&("drop", &name, options.if_exists), 4096)?;
        let hash = digest(request.as_slice());
        let now = self.now_ms();
        if self.create_receipt(&options.operation_id, now).is_some() {
            return Err(CatalogError::Conflict("DDL ID belongs to CREATE".into()));
        }
        if let Some(r) = self.drop_receipt(&options.operation_id, now) {
            return if r.request_digest == hash {
                Ok(r.clone())
            } else {
                Err(CatalogError::Conflict("DROP ID reused".into()))
            };
        }
        if let Some(p) = &self.pending {
            if p.receipt.operation_id != options.operation_id {
                return Err(p.unknown());
            }
            let receipt = p
                .drop_receipt
                .as_ref()
                .filter(|r| r.request_digest == hash)
                .ok_or_else(|| CatalogError::Conflict("DDL ID reused".into()))?
                .clone();
            self.attempt(self.limits.deadline()).await?;
            return Ok(receipt);
        }
        let definition = self
            .view
            .definitions
            .iter()
            .find(|d| d.name() == name)
            .cloned();
        if definition.is_none() && !options.if_exists {
            return Err(CatalogError::NotFound);
        }
        let generation = self
            .view
            .pointer
            .generation
            .checked_add(1)
            .ok_or(CatalogError::ResourceExhausted)?;
        let publication = fresh_id();
        let receipt = DropReceipt {
            operation_id: options.operation_id.clone(),
            identity: definition.as_ref().map(|d| d.identity().clone()),
            generation,
            publication_id: publication.clone(),
            request_digest: hash,
            expires_at_ms: now.saturating_add(self.limits.catalog.receipt_ttl.as_millis() as u64),
        };
        let retired = definition.as_ref().map(|d| RetiredHistory {
            definition: d.definition(),
            retire_after_ms: now
                .saturating_add(self.limits.catalog.drop_retention.as_millis() as u64),
            operation: options.operation_id.clone(),
            publication: publication.clone(),
        });
        let mut snapshot = self.proposal(generation, now);
        snapshot.tables.retain(|d| d.name != name);
        snapshot.drops.push(receipt.clone());
        if let Some(retired) = &retired {
            snapshot.retired.push(retired.clone());
        }
        let definitions = disk::definitions(&snapshot, &self.limits)?;
        let snapshot_bytes = disk::encode(&snapshot, self.limits.max())?;
        if let Some(id) = &receipt.identity {
            self.lifecycle
                .begin_drop(id.clone(), options.operation_id.clone())
                .await?;
        }
        let deadline = self.limits.deadline();
        let proposal = async {
            let snapshot_id = disk::immutable(
                self.objects.as_ref(),
                disk::key(format!("rust-v1/catalog/snapshots/{publication}.json"))?,
                snapshot_bytes,
                &self.limits,
                deadline,
            )
            .await?;
            let pointer = Pointer {
                format: 1,
                database: self.view.pointer.database.clone(),
                generation,
                publication,
                fence: self.view.pointer.fence.clone(),
                snapshot: snapshot_id,
            };
            let bytes = disk::encode(&pointer, CURRENT_POINTER_BYTES)?;
            Ok::<_, CatalogError>((pointer, bytes))
        }
        .await;
        let (pointer, bytes) = match proposal {
            Ok(p) => p,
            Err(e) => {
                if let Some(id) = &receipt.identity {
                    self.lifecycle
                        .abort_drop(id.clone(), options.operation_id)
                        .await?;
                }
                return Err(before_publication(e));
            }
        };
        // The common resolution owner uses this private envelope only for ID/digest.
        // A no-op DROP creates no history and persists only the optional-identity receipt.
        let control_receipt = DdlReceipt {
            operation_id: receipt.operation_id.clone(),
            identity: receipt.identity.clone().unwrap_or(TableHistory {
                table_id: "no-op".into(),
                history_id: "no-op".into(),
            }),
            generation,
            publication_id: receipt.publication_id.clone(),
            created: false,
            request_digest: hash,
            expires_at_ms: receipt.expires_at_ms,
        };
        self.pending = Some(Pending {
            next: View {
                pointer,
                version: self.view.version.clone(),
                snapshot,
                definitions,
            },
            bytes,
            condition: self.view.version.clone(),
            receipt: control_receipt,
            prepared: None,
            uncertain: false,
            drop_receipt: Some(receipt.clone()),
            retired,
        });
        self.attempt(deadline).await?;
        Ok(receipt)
    }

    fn unresolved(&self, operation: &str) -> Result<&Pending<L::Prepared>, CatalogError> {
        match &self.stopped {
            Some(Stop::Fenced) => return Err(CatalogError::Fenced),
            Some(Stop::Installation(reason)) => {
                return Err(CatalogError::RecoveryRequired(reason.clone()));
            }
            None => {}
        }
        let pending = self.pending.as_ref().ok_or(CatalogError::NotFound)?;
        if pending.receipt.operation_id != operation {
            return Err(pending.unknown());
        }
        Ok(pending)
    }

    async fn resolve_drop(&mut self, operation: String) -> Result<DropReceipt, CatalogError> {
        let now = self.now_ms();
        if let Some(receipt) = self.drop_receipt(&operation, now) {
            return Ok(receipt.clone());
        }
        if self.create_receipt(&operation, now).is_some() {
            return Err(CatalogError::Conflict("use resolve_ddl for CREATE".into()));
        }
        let receipt = self
            .unresolved(&operation)?
            .drop_receipt
            .clone()
            .ok_or_else(|| CatalogError::Conflict("use resolve_ddl for CREATE".into()))?;
        self.attempt(self.limits.deadline()).await?;
        Ok(receipt)
    }

    async fn resolve(&mut self, operation: String) -> Result<DdlReceipt, CatalogError> {
        let now = self.now_ms();
        if let Some(receipt) = self.create_receipt(&operation, now) {
            return Ok(receipt.clone());
        }
        if self.drop_receipt(&operation, now).is_some() {
            return Err(CatalogError::Conflict("use resolve_drop for DROP".into()));
        }
        let pending = self.unresolved(&operation)?;
        if pending.drop_receipt.is_some() {
            return Err(CatalogError::Conflict("use resolve_drop for DROP".into()));
        }
        let receipt = pending.receipt.clone();
        self.attempt(self.limits.deadline()).await?;
        Ok(receipt)
    }

    async fn install(&mut self, version: ObjectVersion) -> Result<(), CatalogError> {
        let pending = self
            .pending
            .as_ref()
            .ok_or_else(|| CatalogError::Corruption("missing proposal".into()))?;
        if let Some(token) = &pending.prepared
            && let Err(error) = self
                .lifecycle
                .activate(
                    token,
                    ActivationProof {
                        operation: pending.receipt.operation_id.clone(),
                        identity: pending.receipt.identity.clone(),
                        generation: pending.receipt.generation,
                        publication: pending.receipt.publication_id.clone(),
                    },
                )
                .await
        {
            let reason = error.to_string();
            self.stopped = Some(Stop::Installation(reason.clone()));
            return Err(CatalogError::RecoveryRequired(reason));
        }
        if let Some(retired) = pending.retired.clone()
            && let Err(error) = self.lifecycle.commit_drop(retired).await
        {
            let reason = error.to_string();
            self.stopped = Some(Stop::Installation(reason.clone()));
            return Err(CatalogError::RecoveryRequired(reason));
        }
        if let Some(mut pending) = self.pending.take() {
            pending.next.version = version;
            self.view = pending.next;
        }
        Ok(())
    }

    // Only the original authority permits another conditional PUT. A foreign
    // version fences this owner without establishing the original outcome.
    async fn confirm(
        &mut self,
        deadline: tokio::time::Instant,
    ) -> Result<Option<ObjectVersion>, CatalogError> {
        let pending = self.pending.as_ref().expect("pending publication");
        let object = disk::read(
            self.objects.as_ref(),
            ReadTarget::Latest(disk::key(CURRENT)?),
            CURRENT_POINTER_BYTES,
            &self.limits,
            deadline,
        )
        .await
        .map_err(|_| pending.unknown())?;
        if object.bytes.as_slice() == pending.bytes.as_slice() {
            return Ok(Some(object.identity.version));
        }
        if object.identity.version != pending.condition {
            self.stopped = Some(Stop::Fenced);
            return Err(pending.unknown());
        }
        Ok(None)
    }

    async fn attempt(&mut self, deadline: tokio::time::Instant) -> Result<(), CatalogError> {
        if self.pending.as_ref().is_some_and(|p| p.uncertain)
            && let Some(version) = self.confirm(deadline).await?
        {
            return self.install(version).await;
        }
        for _ in 0..self.limits.objects.resolution_attempts {
            let pending = self
                .pending
                .as_ref()
                .ok_or_else(|| CatalogError::Corruption("missing proposal".into()))?;
            let uncertain = pending.uncertain;
            let result = disk::put(
                self.objects.as_ref(),
                disk::key(CURRENT)?,
                pending.bytes.clone(),
                WriteCondition::IfVersion(pending.condition.clone()),
                &self.limits,
                deadline,
            )
            .await;
            match result {
                Ok(id) => return self.install(id.version).await,
                Err(
                    ObjectError::OutcomeUnknown(_)
                    | ObjectError::Unclassified { writing: true, .. },
                ) => {
                    if let Some(p) = &mut self.pending {
                        p.uncertain = true;
                    }
                }
                Err(error) if !uncertain => {
                    if matches!(error, ObjectError::PreconditionFailed) {
                        self.stopped = Some(Stop::Fenced);
                    }
                    if let Some(pending) = self.pending.take() {
                        if let Some(token) = &pending.prepared {
                            self.lifecycle
                                .abort(token, rejected(&pending.receipt))
                                .await?;
                        }
                        if let Some(drop) = &pending.drop_receipt
                            && let Some(identity) = &drop.identity
                            && self.stopped.is_none()
                        {
                            self.lifecycle
                                .abort_drop(identity.clone(), drop.operation_id.clone())
                                .await?;
                        }
                    }
                    return Err(error.into());
                }
                Err(_) => {} // A retry rejection never rejects the original uncertain write.
            }
            if let Some(version) = self.confirm(deadline).await? {
                return self.install(version).await;
            }
        }
        Err(self
            .pending
            .as_ref()
            .expect("pending publication")
            .unknown())
    }
}
fn rejected(receipt: &DdlReceipt) -> RejectedDdl {
    RejectedDdl {
        operation: receipt.operation_id.clone(),
        identity: receipt.identity.clone(),
    }
}
fn before_publication(error: CatalogError) -> CatalogError {
    match error {
        CatalogError::OutcomeUnknown { .. }
        | CatalogError::Object(
            ObjectError::OutcomeUnknown(_) | ObjectError::Unclassified { writing: true, .. },
        ) => CatalogError::PreparationUncertain(error.to_string()),
        other => other,
    }
}
fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis().min(u128::from(u64::MAX)) as u64)
        .unwrap_or(0)
}
