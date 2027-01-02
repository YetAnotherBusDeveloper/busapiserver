-- D1 primary, no read replica/session needed. One row owns the entire cluster,
-- including any uncertain hand-off or a failed rollback. Never expire a running lease.
CREATE TABLE jobs (
  seq INTEGER PRIMARY KEY AUTOINCREMENT,
  id TEXT NOT NULL UNIQUE, actor TEXT NOT NULL, request_key TEXT NOT NULL UNIQUE,
  action TEXT NOT NULL, sha TEXT NOT NULL, target TEXT NOT NULL, nodes TEXT NOT NULL,
  inventory TEXT NOT NULL, pins TEXT NOT NULL DEFAULT '{}', created INTEGER NOT NULL, started INTEGER, ended INTEGER,
  state TEXT NOT NULL DEFAULT 'queued' CHECK (state IN
    ('queued','dispatching','running','attention','success','failed','recovered')),
  run TEXT UNIQUE, claimed INTEGER, outcome TEXT, error TEXT
);
CREATE UNIQUE INDEX cluster_lock ON jobs((1)) WHERE state IN ('dispatching','running','attention');
CREATE UNIQUE INDEX pending_plan ON jobs(action,sha,nodes) WHERE state IN ('queued','dispatching','running','attention');
CREATE INDEX fifo ON jobs(state, seq);
CREATE TABLE events (
  seq INTEGER PRIMARY KEY AUTOINCREMENT, job TEXT NOT NULL, node TEXT NOT NULL,
  phase TEXT NOT NULL, sha TEXT NOT NULL, at INTEGER NOT NULL, FOREIGN KEY(job) REFERENCES jobs(id)
);
CREATE INDEX timeline ON events(job, seq);
-- Keep dashboard polling proportional to node count, not deployment history.
CREATE TABLE last_change (node TEXT PRIMARY KEY, last INTEGER NOT NULL);
CREATE TRIGGER record_change AFTER INSERT ON events WHEN NEW.phase IN ('confirmed','rolled_back') BEGIN
  INSERT INTO last_change(node,last) VALUES(NEW.node,NEW.at)
    ON CONFLICT(node) DO UPDATE SET last=max(last,excluded.last);
END;
CREATE TABLE audit (seq INTEGER PRIMARY KEY AUTOINCREMENT, at INTEGER DEFAULT (unixepoch()),
  actor TEXT NOT NULL, action TEXT NOT NULL, subject TEXT NOT NULL);
CREATE TRIGGER job_created AFTER INSERT ON jobs BEGIN
  INSERT INTO audit(actor,action,subject) VALUES(NEW.actor,'queued:'||NEW.action,NEW.id);
END;
CREATE TRIGGER job_state AFTER UPDATE OF state ON jobs WHEN NEW.state != OLD.state BEGIN
  INSERT INTO audit(actor,action,subject) VALUES('system',NEW.state,NEW.id);
END;
CREATE TABLE probes (id TEXT PRIMARY KEY, checked INTEGER NOT NULL, data TEXT NOT NULL, problem TEXT NOT NULL);
CREATE TRIGGER first_problem AFTER INSERT ON probes WHEN NEW.problem != '' BEGIN
  INSERT INTO audit(actor,action,subject) VALUES('monitor',NEW.problem,NEW.id);
END;
CREATE TRIGGER probe_transition AFTER UPDATE ON probes WHEN NEW.problem != OLD.problem BEGIN
  INSERT INTO audit(actor,action,subject) VALUES('monitor',coalesce(nullif(NEW.problem,''),'healthy'),NEW.id);
END;
CREATE TABLE settings (id TEXT PRIMARY KEY, name TEXT NOT NULL, priority INTEGER NOT NULL);
CREATE TABLE nonces (nonce TEXT PRIMARY KEY, expires INTEGER NOT NULL);
CREATE INDEX expiry ON nonces(expires);
