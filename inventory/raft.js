// =============================================================================
// Raft Consensus Module (Zero-dependency, HTTP-based over RAFT_PORT)
// =============================================================================
// Implements:
//   - Leader Election (RequestVote RPC + randomized election timeout)
//   - Log Replication (AppendEntries RPC + heartbeats + majority commit)
//   - Deterministic State Machine application callback
//   - Follower-to-Leader HTTP write proxy helper
//   - Prometheus Raft metrics:
//       raft_is_leader, raft_current_term, raft_commit_index,
//       raft_replication_latency_seconds
// =============================================================================

const http = require('http');

class RaftNode {
  constructor({
    nodeId,
    raftPort,
    httpPort,
    peersRaw,
    applyCommand,
    metrics,
    electionTimeoutMinMs = 300,
    electionTimeoutMaxMs = 600,
    heartbeatIntervalMs = 100,
  }) {
    this.nodeId = nodeId;
    this.raftPort = Number(raftPort) || 9005;
    this.httpPort = Number(httpPort) || 8005;
    this.applyCommand = applyCommand;
    this.metrics = metrics;
    this.electionTimeoutMinMs = electionTimeoutMinMs;
    this.electionTimeoutMaxMs = electionTimeoutMaxMs;
    this.heartbeatIntervalMs = heartbeatIntervalMs;

    // Parse RAFT_PEERS: "id1=host1:9005,id2=host2:9005,id3=host3:9005"
    this.peers = new Map(); // id -> { id, raftHost, raftPort, httpHost, httpPort }
    if (peersRaw && peersRaw.trim()) {
      for (const entry of peersRaw.split(',')) {
        const trimmed = entry.trim();
        if (!trimmed) continue;
        const [id, addr] = trimmed.split('=');
        if (!id || !addr) continue;
        const [host, portStr] = addr.split(':');
        this.peers.set(id.trim(), {
          id: id.trim(),
          raftHost: host.trim(),
          raftPort: Number(portStr) || this.raftPort,
          httpHost: host.trim(),
          httpPort: this.httpPort,
        });
      }
    }

    // Fallback for standalone single-node execution (e.g. docker-compose without RAFT_PEERS)
    if (this.peers.size === 0) {
      this.peers.set(this.nodeId, {
        id: this.nodeId,
        raftHost: '127.0.0.1',
        raftPort: this.raftPort,
        httpHost: '127.0.0.1',
        httpPort: this.httpPort,
      });
    }

    this.otherPeers = Array.from(this.peers.values()).filter((p) => p.id !== this.nodeId);
    this.totalNodes = this.peers.size;
    this.majority = Math.floor(this.totalNodes / 2) + 1;

    // Raft persistent & volatile state
    this.role = 'follower'; // 'follower' | 'candidate' | 'leader'
    this.currentTerm = 0;
    this.votedFor = null;
    this.leaderId = null;

    // 1-indexed log with sentinel entry at index 0
    this.log = [{ term: 0, index: 0, command: null }];
    this.commitIndex = 0;
    this.lastApplied = 0;

    // Leader-only replication state
    this.nextIndex = new Map();
    this.matchIndex = new Map();
    this.peerInFlight = new Map();
    this.peerDirty = new Map();

    // Pending client proposals waiting for commit & apply: index -> { resolve, startNs, term }
    this.pendingProposals = new Map();

    this.electionTimer = null;
    this.heartbeatTimer = null;
    this.raftServer = null;
    this.stopped = false;

    this._syncMetrics();
  }

  start() {
    this.raftServer = http.createServer((req, res) => this._handleRaftHttp(req, res));
    this.raftServer.listen(this.raftPort, () => {
      console.log(
        `[Raft:${this.nodeId}] RPC server listening on port ${this.raftPort} (cluster size=${this.totalNodes}, majority=${this.majority})`
      );
      if (this.totalNodes === 1) {
        this._becomeLeader();
      } else {
        this._resetElectionTimer();
      }
    });
  }

  stop() {
    this.stopped = true;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
    if (this.raftServer) this.raftServer.close();
  }

  getStatus() {
    return {
      nodeId: this.nodeId,
      role: this.role,
      isLeader: this.role === 'leader',
      currentTerm: this.currentTerm,
      leaderId: this.leaderId,
      commitIndex: this.commitIndex,
      lastApplied: this.lastApplied,
      logLength: this.log.length - 1,
      clusterSize: this.totalNodes,
    };
  }

  getLeaderHttpTarget() {
    if (!this.leaderId || this.leaderId === this.nodeId) return null;
    const peer = this.peers.get(this.leaderId);
    if (!peer) return null;
    return { host: peer.httpHost, port: peer.httpPort };
  }

  // Propose a command on the leader. Returns a Promise resolving to the state-machine result.
  propose(command) {
    if (this.role !== 'leader') {
      return Promise.resolve({
        notLeader: true,
        leaderId: this.leaderId,
      });
    }

    const index = this.log.length;
    const term = this.currentTerm;
    const entry = { term, index, command };
    this.log.push(entry);

    return new Promise((resolve) => {
      this.pendingProposals.set(index, {
        resolve,
        startNs: process.hrtime.bigint(),
        term,
      });

      if (this.totalNodes === 1) {
        this._advanceCommitIndex();
      } else {
        this._broadcastAppendEntries();
      }
    });
  }

  // ===========================================================================
  // STATE TRANSITIONS
  // ===========================================================================

  _becomeFollower(newTerm, leaderId = null) {
    const prevRole = this.role;
    if (newTerm > this.currentTerm) {
      this.currentTerm = newTerm;
      this.votedFor = null;
    }
    this.role = 'follower';
    if (leaderId !== undefined) this.leaderId = leaderId;

    if (this.heartbeatTimer) {
      clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = null;
    }

    if (prevRole === 'leader') {
      this._failPendingProposals('Leadership lost');
    }

    this._syncMetrics();
    this._resetElectionTimer();
  }

  _becomeLeader() {
    if (this.stopped) return;
    this.role = 'leader';
    this.leaderId = this.nodeId;
    if (this.electionTimer) {
      clearTimeout(this.electionTimer);
      this.electionTimer = null;
    }

    const nextIdx = this.log.length;
    for (const peer of this.otherPeers) {
      this.nextIndex.set(peer.id, nextIdx);
      this.matchIndex.set(peer.id, 0);
      this.peerInFlight.set(peer.id, false);
      this.peerDirty.set(peer.id, false);
    }

    console.log(`[Raft:${this.nodeId}] Became LEADER in term ${this.currentTerm} (commitIndex=${this.commitIndex})`);
    this._syncMetrics();

    if (this.totalNodes > 1) {
      this._broadcastAppendEntries();
      if (this.heartbeatTimer) clearInterval(this.heartbeatTimer);
      this.heartbeatTimer = setInterval(() => {
        if (this.role === 'leader' && !this.stopped) {
          this._broadcastAppendEntries();
        }
      }, this.heartbeatIntervalMs);
    }
  }

  _resetElectionTimer() {
    if (this.stopped || this.totalNodes === 1) return;
    if (this.electionTimer) clearTimeout(this.electionTimer);
    const delay =
      this.electionTimeoutMinMs +
      Math.floor(Math.random() * (this.electionTimeoutMaxMs - this.electionTimeoutMinMs));
    this.electionTimer = setTimeout(() => this._startElection(), delay);
  }

  async _startElection() {
    if (this.stopped || this.role === 'leader') return;

    this.role = 'candidate';
    this.currentTerm += 1;
    this.votedFor = this.nodeId;
    this.leaderId = null;
    this._syncMetrics();
    this._resetElectionTimer();

    const electionTerm = this.currentTerm;
    const lastEntry = this.log[this.log.length - 1];
    let votesGranted = 1; // vote for self

    console.log(`[Raft:${this.nodeId}] Starting election for term ${electionTerm}`);

    const votePromises = this.otherPeers.map((peer) =>
      this._sendRpc(peer, '/raft/request-vote', {
        term: electionTerm,
        candidateId: this.nodeId,
        lastLogIndex: lastEntry.index,
        lastLogTerm: lastEntry.term,
      }).then((resp) => {
        if (!resp || this.role !== 'candidate' || this.currentTerm !== electionTerm) return;
        if (resp.term > this.currentTerm) {
          this._becomeFollower(resp.term, null);
          return;
        }
        if (resp.voteGranted) {
          votesGranted += 1;
          if (votesGranted >= this.majority && this.role === 'candidate') {
            this._becomeLeader();
          }
        }
      })
    );

    await Promise.all(votePromises);
  }

  // ===========================================================================
  // REPLICATION & COMMIT
  // ===========================================================================

  _broadcastAppendEntries() {
    for (const peer of this.otherPeers) {
      this._replicateToPeer(peer);
    }
  }

  async _replicateToPeer(peer) {
    if (this.stopped || this.role !== 'leader') return;
    if (this.peerInFlight.get(peer.id)) {
      this.peerDirty.set(peer.id, true);
      return;
    }

    this.peerInFlight.set(peer.id, true);
    this.peerDirty.set(peer.id, false);

    try {
      const termAtSend = this.currentTerm;
      const nextIdx = this.nextIndex.get(peer.id) || 1;
      const prevLogIndex = nextIdx - 1;
      const prevLogTerm = this.log[prevLogIndex] ? this.log[prevLogIndex].term : 0;
      const entries = this.log.slice(nextIdx);

      const resp = await this._sendRpc(peer, '/raft/append-entries', {
        term: termAtSend,
        leaderId: this.nodeId,
        prevLogIndex,
        prevLogTerm,
        entries,
        leaderCommit: this.commitIndex,
      });

      if (!resp || this.role !== 'leader' || this.currentTerm !== termAtSend) return;

      if (resp.term > this.currentTerm) {
        this._becomeFollower(resp.term, null);
        return;
      }

      if (resp.success) {
        const newMatch = prevLogIndex + entries.length;
        if (newMatch > (this.matchIndex.get(peer.id) || 0)) {
          this.matchIndex.set(peer.id, newMatch);
        }
        this.nextIndex.set(peer.id, newMatch + 1);
        this._advanceCommitIndex();
      } else {
        const decremented = Math.max(1, (resp.conflictIndex || nextIdx - 1));
        this.nextIndex.set(peer.id, Math.min(decremented, this.log.length));
        this.peerDirty.set(peer.id, true);
      }
    } finally {
      this.peerInFlight.set(peer.id, false);
      if (this.peerDirty.get(peer.id) && this.role === 'leader' && !this.stopped) {
        setImmediate(() => this._replicateToPeer(peer));
      }
    }
  }

  _advanceCommitIndex() {
    let newCommit = this.commitIndex;
    for (let n = this.log.length - 1; n > this.commitIndex; n--) {
      if (this.log[n].term !== this.currentTerm) continue;
      let count = 1; // leader itself
      for (const peer of this.otherPeers) {
        if ((this.matchIndex.get(peer.id) || 0) >= n) {
          count += 1;
        }
      }
      if (count >= this.majority) {
        newCommit = n;
        break;
      }
    }

    if (newCommit > this.commitIndex) {
      this.commitIndex = newCommit;
      this._applyCommitted();
      this._syncMetrics();
    }
  }

  _applyCommitted() {
    while (this.lastApplied < this.commitIndex) {
      this.lastApplied += 1;
      const entry = this.log[this.lastApplied];
      let result = null;
      if (entry && entry.command) {
        result = this.applyCommand(entry.command);
      }

      const pending = this.pendingProposals.get(this.lastApplied);
      if (pending) {
        this.pendingProposals.delete(this.lastApplied);
        const seconds = Number(process.hrtime.bigint() - pending.startNs) / 1e9;
        if (this.metrics && this.metrics.raftReplicationLatencySeconds) {
          this.metrics.raftReplicationLatencySeconds.observe(seconds);
        }
        pending.resolve({ committed: true, result });
      }
    }
  }

  _failPendingProposals(reason) {
    for (const [idx, pending] of this.pendingProposals.entries()) {
      this.pendingProposals.delete(idx);
      pending.resolve({ committed: false, error: reason });
    }
  }

  _syncMetrics() {
    if (!this.metrics) return;
    if (this.metrics.raftIsLeader) {
      this.metrics.raftIsLeader.set(this.role === 'leader' ? 1 : 0);
    }
    if (this.metrics.raftCurrentTerm) {
      this.metrics.raftCurrentTerm.set(this.currentTerm);
    }
    if (this.metrics.raftCommitIndex) {
      this.metrics.raftCommitIndex.set(this.commitIndex);
    }
  }

  // ===========================================================================
  // RAFT RPC SERVER & CLIENT
  // ===========================================================================

  _handleRaftHttp(req, res) {
    if (req.method !== 'POST') {
      res.writeHead(405);
      return res.end();
    }

    let raw = '';
    req.on('data', (chunk) => {
      raw += chunk;
    });
    req.on('end', () => {
      let body;
      try {
        body = JSON.parse(raw || '{}');
      } catch {
        res.writeHead(400);
        return res.end();
      }

      let response;
      if (req.url === '/raft/request-vote') {
        response = this._onRequestVote(body);
      } else if (req.url === '/raft/append-entries') {
        response = this._onAppendEntries(body);
      } else {
        res.writeHead(404);
        return res.end();
      }

      res.writeHead(200, { 'Content-Type': 'application/json' });
      res.end(JSON.stringify(response));
    });
  }

  _onRequestVote({ term, candidateId, lastLogIndex, lastLogTerm }) {
    if (term < this.currentTerm) {
      return { term: this.currentTerm, voteGranted: false };
    }

    if (term > this.currentTerm) {
      this._becomeFollower(term, null);
    }

    const myLast = this.log[this.log.length - 1];
    const logUpToDate =
      lastLogTerm > myLast.term ||
      (lastLogTerm === myLast.term && lastLogIndex >= myLast.index);

    if ((this.votedFor === null || this.votedFor === candidateId) && logUpToDate) {
      this.votedFor = candidateId;
      this._resetElectionTimer();
      this._syncMetrics();
      return { term: this.currentTerm, voteGranted: true };
    }

    return { term: this.currentTerm, voteGranted: false };
  }

  _onAppendEntries({ term, leaderId, prevLogIndex, prevLogTerm, entries, leaderCommit }) {
    if (term < this.currentTerm) {
      return { term: this.currentTerm, success: false };
    }

    if (term > this.currentTerm || this.role !== 'follower') {
      this._becomeFollower(term, leaderId);
    } else {
      this.leaderId = leaderId;
      this._resetElectionTimer();
    }

    // Consistency check
    if (prevLogIndex >= this.log.length) {
      return { term: this.currentTerm, success: false, conflictIndex: this.log.length };
    }
    if (this.log[prevLogIndex].term !== prevLogTerm) {
      const conflictTerm = this.log[prevLogIndex].term;
      let firstIdx = prevLogIndex;
      while (firstIdx > 1 && this.log[firstIdx - 1].term === conflictTerm) {
        firstIdx -= 1;
      }
      return { term: this.currentTerm, success: false, conflictIndex: firstIdx };
    }

    // Append new entries, truncating conflicting ones if needed
    let idx = prevLogIndex + 1;
    for (const entry of entries || []) {
      if (idx < this.log.length) {
        if (this.log[idx].term !== entry.term) {
          this.log.length = idx;
          this.log.push(entry);
        }
      } else {
        this.log.push(entry);
      }
      idx += 1;
    }

    if (leaderCommit > this.commitIndex) {
      this.commitIndex = Math.min(leaderCommit, this.log.length - 1);
      this._applyCommitted();
    }

    this._syncMetrics();
    return { term: this.currentTerm, success: true };
  }

  _sendRpc(peer, path, payload) {
    return new Promise((resolve) => {
      const data = JSON.stringify(payload);
      const req = http.request(
        {
          hostname: peer.raftHost,
          port: peer.raftPort,
          path,
          method: 'POST',
          headers: {
            'Content-Type': 'application/json',
            'Content-Length': Buffer.byteLength(data),
          },
          timeout: 250,
        },
        (res) => {
          let raw = '';
          res.on('data', (c) => {
            raw += c;
          });
          res.on('end', () => {
            try {
              resolve(JSON.parse(raw));
            } catch {
              resolve(null);
            }
          });
        }
      );

      req.on('timeout', () => {
        req.destroy();
        resolve(null);
      });
      req.on('error', () => resolve(null));
      req.write(data);
      req.end();
    });
  }
}

module.exports = { RaftNode };
