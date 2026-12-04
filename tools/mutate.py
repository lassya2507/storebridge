"""Break the code on purpose, one bug at a time, and check a test catches each.

Usage (from the repo root):  python3 -I tools/mutate.py "$PWD" [target ...]
Targets: scanner, ledger, connector, csv, outbox, sender, kafka-setup, options, worker, sensor-parser,
timestamps, shift-mapper, tokens, scheduling, scheduling-setup, scheduling-api (default: all of these);
real-run-sender, real-run-publisher, real-run-consumer, real-run-replay, real-run-trace-publisher,
real-run-trace-consumer (through tools/run_agent.py, about 5 minutes a bug), demo-policy (through
tools/demo_check.py in Chrome, about 3 minutes): only when named.
Dashboard page (npm): page-alerts, page-dashboard, page-signin, page-api, page-live, page-build, page-check.
Simulator: sim-generator, replay. Cloud service (needs Docker): cloud-envelope, cloud-store, cloud-schema, cloud-schema-alerts,
cloud-schema-code, cloud-consumer, cloud-rules, cloud-kafka, cloud-setup, cloud-dashboard, cloud-store-reader,
cloud-changes, cloud-listener, cloud-hub. Tracing (ADR 020): trace-outbox, trace-connector, trace-scheduling,
trace-sender (agent); trace-cloud-header, trace-cloud-consumer, trace-cloud-store, trace-cloud-rules, trace-cloud-schema.
Each mutation is applied to the original source, the tests for that class are run, and the
original file is always restored, even if the script is interrupted. A pattern that no longer
matches stops the run: update it rather than let a mutation go untested.
"""
import re
import subprocess
import sys
from pathlib import Path

REAL_RUN = "tools/run_agent.py"
DEMO = "tools/demo_check.py"  # the replayed day in Chrome; about 3 minutes a bug
TARGETS = {
    "scanner": ("src/EdgeAgent/FileDrop/DropFolderScanner.cs", "DropFolderScannerTests", {
        "M1 ready on first sighting": (
            "            _seen[path] = new Observation(size, lastWrite, UnchangedSince: now);\n            return Readiness.NotReady;",
            "            _seen[path] = new Observation(size, lastWrite, UnchangedSince: now);\n            return Readiness.Ready;"),
        "M2 compare size only": (" || before.LastWrite != lastWrite", ""),
        "M3 size limit >= instead of >": ("size > _maxFileBytes", "size >= _maxFileBytes"),
        "M4 ignore the settle time": ("if (now - before.UnchangedSince < _settleTime)", "if (path.Length < 0)"),
        "M5 settle clock not restarted on change": ("UnchangedSince: now)", "UnchangedSince: before?.UnchangedSince ?? now)"),
        "M6 deleted files never forgotten": ("_seen.Remove(gone);", "_ = gone;"),
        "M7 settle <= instead of <": ("UnchangedSince < _settleTime", "UnchangedSince <= _settleTime"),
        "M8 case-sensitive file pattern": ("MatchCasing.CaseInsensitive", "MatchCasing.CaseSensitive"),
        "M9 links not checked": ("(file.Attributes & FileAttributes.ReparsePoint) != 0", "file.Name.Length < 0"),
        "M10 zero bytes treated as ready": ("return Readiness.Empty;", "return Readiness.Ready;"),
        "M11 empty reported on first sighting": (
            "        if (size > _maxFileBytes)",
            "        if (size == 0) return Readiness.Empty;\n        if (size > _maxFileBytes)"),
        "M12 links quietly left waiting": ("default, Readiness.Refused)", "default, Readiness.NotReady)"),
        "M13 newline not required": ("if (endsWithNewline)", "if (endsWithNewline || path.Length > 0)"),
        "M14 unterminated flagged after the short wait": (">= _unterminatedAfter", ">= _settleTime"),
        "M15 permission error left waiting": (
            "catch (UnauthorizedAccessException)\n        {\n            return Readiness.Refused;",
            "catch (UnauthorizedAccessException)\n        {\n            return Readiness.NotReady;"),
        "M16 unterminated never flagged": ("? Readiness.Unterminated : Readiness.NotReady", "? Readiness.NotReady : Readiness.NotReady"),
    }),
    "ledger": ("src/EdgeAgent/FileDrop/FileLedger.cs", "FileLedgerTests", {
        "L1 cheap check ignores size": ("\n        && entry.SizeBytes == file.SizeBytes", ""),
        "L2 cheap check ignores modified time": ("\n        && entry.LastWriteUtc == file.LastWriteUtc", ""),
        "L3 any outcome matches by fingerprint": (
            "entry.Outcome == FileOutcome.Processed && entry.Sha256 is not null", "entry.Sha256 is not null"),
        "L4 non-final outcomes reloaded after restart": (
            "if (entry.IsFinal)\n            {\n                Add(entry);",
            "if (entry.Path.Length > 0)\n            {\n                Add(entry);"),
        "L8 duplicate not final": (
            "Outcome is FileOutcome.Processed or FileOutcome.Duplicate", "Outcome is FileOutcome.Processed"),
        "L10 a later entry for a path does not replace the earlier": (
            "_byPath[entry.Path] = entry;", "_byPath.TryAdd(entry.Path, entry);"),
    }),
    # A mutation is one (old, new) pair, or a list of pairs applied together.
    "connector": ("src/EdgeAgent/FileDrop/FileDropConnector.cs", "FileDropConnectorTests", {
        "C1 a storage failure is swallowed": (
            "_store.Save(entry, read);", "try { _store.Save(entry, read); } catch (InvalidOperationException) { }"),
        "C9 marked done in memory before it is saved": (
            "            _store.Save(entry, read);\n            _ledger.Add(entry);\n",
            "            _ledger.Add(entry);\n            _store.Save(entry, read);\n"),
        "C2 no cheap ledger check": (
            "if (file.Readiness == Readiness.NotReady || _ledger.IsKnown(file))",
            "if (file.Readiness == Readiness.NotReady)"),
        "C3 files read before they are finished": [
            ("file.Readiness == Readiness.NotReady || ", ""),
            ("Readiness.Ready => Process(file, unterminated: false)",
             "Readiness.Ready or Readiness.NotReady => Process(file, unterminated: false)")],
        "C4 no duplicate check": (
            "if (_ledger.FindProcessed(sha) is { } original)",
            "if (_ledger.FindProcessed(sha) is { } original && original.Path.Length < 0)"),
        "C5 cut-off file parsed whole": (
            "new MemoryStream(bytes, 0, parseLength, writable: false)",
            "new MemoryStream(bytes, 0, bytes.Length, writable: false)"),
        "C6 rejected file treated as processed": (
            "if (result.FileRejected)", "if (result.FileRejected && result.Records.Count > 0)"),
        "C7 refused link not recorded, so re-reported every pass": (
            'Readiness.Refused => (Entry(file, null, FileOutcome.Refused, "a link, or a file the agent may not open; not opened"), null)',
            "Readiness.Refused => null"),
        "C8 cut-off last row silently dropped": (
            "quarantined = [.. quarantined,\n"
            "                CsvFile.Quarantine(_storeId, Path.GetFileName(file.Path), completeRows + 1, tail, UnterminatedReason)];",
            "_ = tail;"),
        "R1 no check that it is the same file, grown": (
            "\n        && Sha256Hex(bytes.AsSpan(0, (int)stored.Length)) == stored.Sha256", ""),
        "R2 > instead of >= on complete rows": ("completeRows >= cut ? cut", "completeRows > cut ? cut"),
        "R3 stored part not recorded in the ledger": (
            "with { Stored = stored }", "with { Stored = stored.Rows < 0 ? stored : null }"),
        "R4 resolution never passed to the store": (
            "new SourceRead<T>(file.Path, records, quarantined, resolved)",
            "new SourceRead<T>(file.Path, records, quarantined, null)"),
        "R5 prefix compared one byte short": (
            "Sha256Hex(bytes.AsSpan(0, (int)stored.Length))",
            "Sha256Hex(bytes.AsSpan(0, (int)stored.Length - 1))"),
        "R6 fingerprint taken over the whole file, not the part before the cut": (
            "parseLength == bytes.Length ? sha : Sha256Hex(bytes.AsSpan(0, parseLength))", "sha"),
        "R7 resolves even when the row is still cut off": (
            "earlier?.CutOffRow is { } cut && completeRows >= cut ? cut : null",
            "earlier?.CutOffRow"),
        "G1 a grown file is stored in full again": ("var from = earlier?.Stored?.Rows ?? 0;", "var from = 0;"),
        "G2 the last row stored is stored again": [
            ("r => r.SourceRow > from", "r => r.SourceRow >= from"),
            ("q => q.Row > from", "q => q.Row >= from")],
        "G3 rows counted from the wrong read": (
            "var from = earlier?.Stored?.Rows ?? 0;", "var from = earlier is null ? 0 : completeRows;"),
    }),
    "csv": ("src/EdgeAgent/Csv/CsvFile.cs", "PosCsvParserTests", {
        "K1 byte-order mark kept in the first column name": ("header[0] = header[0].TrimStart('\\uFEFF');", "_ = header;"),
        "K2 lenient UTF-8": ("new(false, throwOnInvalidBytes: true)", "new(false, throwOnInvalidBytes: false)"),
        "K3 a column may appear twice": ("if (!position.TryAdd(header[i], i))", "if (!position.TryAdd(header[i], i) && i < 0)"),
        "K4 a bad row silently dropped": (
            "quarantined.Add(Quarantine(storeId, sourceFile, row, line, reason ?? \"row rejected\"));",
            "_ = reason;"),
        "K5 one bad quote takes the rest of the file with it": (
            "quarantined.Add(Quarantine(storeId, sourceFile, row, line, \"malformed quoting\"));",
            "quarantined.Add(Quarantine(storeId, sourceFile, row, line + reader.ReadToEnd(), \"malformed quoting\"));"),
        "K6 a line over the limit read as a row": (
            "if (line.Length > MaxLineChars)\n            {\n                quarantined.Add",
            "if (line.Length < 0)\n            {\n                quarantined.Add"),
        "K7 a line at the limit quarantined": (
            "if (line.Length > MaxLineChars)\n            {\n                quarantined.Add",
            "if (line.Length >= MaxLineChars)\n            {\n                quarantined.Add"),
        "K8 content rebuilt from the fields, not the line as written": (
            "quarantined.Add(Quarantine(storeId, sourceFile, row, line, reason ?? \"row rejected\"));",
            "quarantined.Add(Quarantine(storeId, sourceFile, row, string.Join(',', fields), reason ?? \"row rejected\"));"),
        "P1 quarantine key ignores the row": (
            "storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)",
            "storeId, sourceFile, content, reason)"),
        "P2 quarantine key ignores the file": (
            "storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)",
            "storeId, row.ToString(CultureInfo.InvariantCulture), content, reason)"),
    }),
    "outbox": ("src/EdgeAgent/Storage/Outbox.cs", "OutboxTests", {
        "G6 the oldest of every event, not of those waiting": (
            "count(dead_reason), min(stored_at) FILTER (WHERE {UnsentRows}) FROM events", "count(dead_reason), min(stored_at) FROM events"),
        "B1 a repeated key stored again": [
            ("key        TEXT NOT NULL UNIQUE,", "key        TEXT NOT NULL,"),
            ("                ON CONFLICT (key) DO NOTHING\n", "")],
        "B2 a file's events and its ledger entry in two transactions": (
            "            if (read is not null) AddEvents(tx, connector, read, entry.Sha256);\n",
            "            if (read is not null) AddEvents(tx, connector, read, entry.Sha256);\n        });\n        InTransaction(tx =>\n        {\n"),
        "B3 a page's shifts and the sync state in two transactions": (
            "            if (page is not null) AddEvents(tx, connector, page, fingerprint: null);\n",
            "            if (page is not null) AddEvents(tx, connector, page, fingerprint: null);\n        });\n        InTransaction(tx =>\n        {\n"),
        "B4 commits that a power cut can undo": ('Execute("PRAGMA synchronous = FULL");', 'Execute("PRAGMA synchronous = NORMAL");'),
        "B5 no lock: two agents share an outbox": ("FileShare.None);", "FileShare.ReadWrite);"),
        "B6 a resolution keyed without the file's fingerprint": ('"resolved", fingerprint ?? ""));', '"resolved"));'),
        "B7 an outbox from a newer agent accepted": ("if (version > SchemaVersion)", "if (version < 0)"),
        "B8 the first sync state kept for ever": (
            "ON CONFLICT (connector) DO UPDATE SET state = excluded.state", "ON CONFLICT (connector) DO NOTHING"),
        "B9 two threads on one connection": (
            "    private void InTransaction(Action<SqliteTransaction> work)\n    {\n        lock (_gate)\n",
            "    private void InTransaction(Action<SqliteTransaction> work)\n    {\n"),
        "B10 the agent's own path stored as the source": (
            "var source = Path.GetFileName(read.Source);", "var source = read.Source;"),
        "B11 a quarantined row saved without what the till wrote": (
            "row.Row, row.Reason, parts[part - 1],", 'row.Row, row.Reason, "",'),
        "B12 only network shares refused, not memory or a filesystem .NET does not recognise": (
            "if (disk.Kind != DriveType.Fixed)", "if (disk.Kind == DriveType.Network)"),
        "B13 the lock file made before the disk is checked": [
            ("        var disk = (probeDisk ?? ProbeDisk)(stateFolder);\n",
             "        _lock = new FileStream(Path.Combine(stateFolder, LockFileName), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);\n"
             "        var disk = (probeDisk ?? ProbeDisk)(stateFolder);\n"),
            ("        _lock = new FileStream(Path.Combine(stateFolder, LockFileName), FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);\n        try\n",
             "        try\n")],
        "B14 the real check always answers 'fixed'": (
            "return (drive.DriveFormat, drive.DriveType);", "return (drive.DriveFormat, DriveType.Fixed);"),
        "B15 the real check asks about another folder": (
            "(probeDisk ?? ProbeDisk)(stateFolder)", "(probeDisk ?? ProbeDisk)(Path.GetTempPath())"),
        "B16 an older outbox not upgraded": (
            "for (var step = version; step < SchemaVersion; step++)",
            "for (var step = version == 0 ? 0 : SchemaVersion; step < SchemaVersion; step++)"),
        "B17 big content stored whole, in one event": (
            "var length = Math.Min(MaxPartChars, content.Length - start);", "var length = content.Length - start;"),
        "B18 a part ends between the two halves of a character": (
            "if (start + length < content.Length && char.IsHighSurrogate(content[start + length - 1]))", "if (start + length < 0)"),
        "B19 every part keyed the same": ("var key = parts.Count == 1 ? row.Key", "var key = parts.Count >= 1 ? row.Key"),
        "B20 a sent event offered again": (
            'UnsentRows = "sent_at IS NULL AND dead_reason IS NULL";', 'UnsentRows = "dead_reason IS NULL";'),
        "B21 a dead letter offered again": (
            'UnsentRows = "sent_at IS NULL AND dead_reason IS NULL";', 'UnsentRows = "sent_at IS NULL";'),
        "B22 no notice for a dead letter": ("if (e.Type != DeadLetteredType)", 'if (e.Type == "none")'),
        "B23 a notice for a notice": ("if (e.Type != DeadLetteredType)", "if (e.Type.Length > 0)"),
        "B24 acknowledged events never marked sent": (
            "                sentSeq.Value = seq;\n                markSent.ExecuteNonQuery();\n",
            "                sentSeq.Value = seq;\n"),
        "B25 only a file that was read says it came": (
            "            AddFileReceived(tx, connector, entry, read);", "            if (read is not null) AddFileReceived(tx, connector, entry, read);"),
        "B26 a file with no rows says nothing": (
            "            AddFileReceived(tx, connector, entry, read);", "            if (read is { Records.Count: > 0 }) AddFileReceived(tx, connector, entry, read);"),
        "B27 a retry after a restart announced again": (
            "entry.Sha256 ?? \"\", entry.Outcome.ToString()));",
            "entry.Sha256 ?? \"\", entry.Outcome.ToString(), entry.RecordedAtUtc.ToString(\"O\", CultureInfo.InvariantCulture)));"),
        "B29 a file not read sends no reason": ("entry.IsFinal ? null : Shorten(entry.Detail)", "null"),
        # The database keeps an event as stored (schema step 3, 2026-12-02).
        "B31 a stored event's key may change": ("BEFORE UPDATE OF seq, key, connector,", "BEFORE UPDATE OF seq, connector,"),
        "B32 a stored event's payload may change": ("source, payload, stored_at ON events", "source, stored_at ON events"),
        "B33 an event deleted before Kafka has it": (
            "WHEN OLD.sent_at IS NULL AND OLD.dead_reason IS NULL", "WHEN OLD.sent_at IS NOT NULL"),
        "B34 a sent event may never be deleted": ("BEFORE DELETE ON events WHEN OLD.sent_at IS NULL AND OLD.dead_reason IS NULL\n", "BEFORE DELETE ON events\n"),
        "B30 a long reason sent whole": ("detail is { Length: > DetailLimit } ? detail[..DetailLimit] : detail", "detail"),
        "B28 quarantined rows counted as lines": (
            "read?.Records.Count ?? 0, read?.Quarantined.Count ?? 0,", "(read?.Records.Count + read?.Quarantined.Count) ?? 0, read?.Quarantined.Count ?? 0,"),
    }),
    "agent-status": ("src/EdgeAgent/Sending/AgentStatus.cs", "OutboxSenderTests", {
        "G1 the status carries an event time": ("string? OldestStoredAt, string SentAtUtc,", "string? OldestStoredAt, string OccurredAtUtc,"),
        "G2 every status under one key": ('var key = $"agent-status-{now.UtcTicks.ToString(CultureInfo.InvariantCulture)}";', 'var key = "agent-status";'),
    }),
    "sender": ("src/EdgeAgent/Sending/OutboxSender.cs", "OutboxSenderTests", {
        "G3 a status sent while Kafka is failing": ("if (_statusEvery is { } every && failures == 0 && ", "if (_statusEvery is { } every && "),
        "G4 a status waits for Kafka for ever": (
            "var waited = Task.Delay(StatusWait, _time, stoppingToken);", "var waited = Task.Delay(Timeout.InfiniteTimeSpan, _time, stoppingToken);"),
        "G5 one status, never another": ("_nextStatus = _time.GetUtcNow() + every;", "_nextStatus = DateTimeOffset.MaxValue;"),
        "G7 the status without the store's time zone": ("(int)every.TotalSeconds, _timeZone);", "(int)every.TotalSeconds, null);"),
        "S1 marked sent without Kafka's acknowledgement": (
            "if (outcome.IsCompleted && outcome.Result is null)", "if (!outcome.IsCompleted || outcome.Result is null)"),
        "S2 a send Kafka did not acknowledge dead-lettered": (
            "failed++; // not acknowledged", 'dead.Add(new DeadLetter(e, "refused", 0)); failed++; // not acknowledged'),
        "S3 an event too big for one message sent anyway": (
            "if (message.Length + _keyBytes > MaxMessageBytes)", "if (message.Length < 0)"),
        "S4 no new publisher after a fatal error": ("        if (fatal)\n", "        if (fatal && failed < 0)\n"),
        "S5 messages keyed by the event, not the store": (
            "sends.Add((e, Outcome(() => _publisher.PublishAsync(_storeId, message))));",
            "sends.Add((e, Outcome(() => _publisher.PublishAsync(e.Key, message))));"),
        "S6 the stored event sent as a string of JSON": ("json.WriteRawValue(e.Payload);", "json.WriteStringValue(e.Payload);"),
        "S7 a payload that is not JSON sent anyway": (
            "json.WriteRawValue(e.Payload);", "json.WriteRawValue(e.Payload, skipInputValidation: true);"),
        "S8 nothing marked when one send of the batch fails": (
            "_outbox.RecordBatch(sent, dead);", "if (failed == 0) _outbox.RecordBatch(sent, dead);"),
        "S9 a stop does not wait for the batch in flight": (
            "await Task.WhenAny(all, Task.Delay(StopGrace, _time, CancellationToken.None)).ConfigureAwait(false);", "_ = all;"),
        "S10 the envelope stamped when sent, not when stored": (
            'json.WriteString("StoredAt", e.StoredAt);',
            'json.WriteString("StoredAt", DateTimeOffset.UtcNow.ToString("O", System.Globalization.CultureInfo.InvariantCulture));'),
    }),
    # What only real Kafka shows: a refused link, a paused broker, how long closing the producer takes.
    "real-run-sender": ("src/EdgeAgent/Sending/OutboxSender.cs", REAL_RUN, {
        "R1 any answer from Kafka taken as an acknowledgement, even an error": (
            "if (outcome.IsCompleted && outcome.Result is null)", "if (outcome.IsCompleted)"),
        "R2 a stop waits for the batch in flight, however long": (
            "await Task.WhenAny(all, Task.Delay(StopGrace, _time, CancellationToken.None)).ConfigureAwait(false);",
            "await all.ConfigureAwait(false);"),
        "R3 the envelope stamped when sent, not when stored": (
            'json.WriteString("StoredAt", e.StoredAt);',
            'json.WriteString("StoredAt", DateTimeOffset.UtcNow.ToString("O", System.Globalization.CultureInfo.InvariantCulture));'),
    }),
    # What only a real broker shows: the offset Kafka keeps is the next message to read, not the last one read.
    "real-run-consumer": ("src/CloudService/Ingest/KafkaSource.cs", REAL_RUN, {
        "R5 the offset stored is the last message read, not the next": ("last.Offset + 1", "last.Offset"),
        "R6 the offset stored skips a message": ("last.Offset + 1", "last.Offset + 2"),
    }),
    "real-run-publisher": ("src/EdgeAgent/Sending/KafkaSetup.cs", REAL_RUN, {
        "R4 the producer flushed before it closes": (
            "public void Dispose() => _producer.Dispose();",
            "public void Dispose()\n    {\n        _producer.Flush(TimeSpan.FromSeconds(30));\n        _producer.Dispose();\n    }"),
    }),
    # Only the real run sends real messages with headers (ADR 020): the trace's header, written and read.
    "real-run-trace-publisher": ("src/EdgeAgent/Sending/KafkaSetup.cs", REAL_RUN, {
        "RT1 the trace header sent under another name than the cloud reads": (
            'new Headers { { "traceparent", Encoding', 'new Headers { { "trace-parent", Encoding'),
    }),
    "real-run-trace-consumer": ("src/CloudService/Ingest/KafkaSource.cs", REAL_RUN, {
        "RT2 the trace header looked up as traceParent: Kafka's header names are case-sensitive": (
            "TryGetLastBytes(Tracing.Header, out var header)", 'TryGetLastBytes("traceParent", out var header)'),
    }),
    "real-run-replay": ("sim/replay.py", REAL_RUN, {
        "P1 readings not held back a tick, through run 5": (
            "readings_until = min([previous or clock, *(e.slot for e in due)])", "readings_until = clock"),
    }),
    "demo-policy": ("src/CloudService/Dashboard/DashboardApp.cs", DEMO, {
        "X1 the policy refuses the page's stylesheet": ("style-src 'self'; img-src", "style-src 'none'; img-src"),
    }),
    "kafka-setup": ("src/EdgeAgent/Sending/KafkaSetup.cs", "KafkaSetupTests", {
        "Q1 plaintext without being allowed": (
            "SecurityProtocol = o.AllowPlaintext ? SecurityProtocol.Plaintext : SecurityProtocol.SaslSsl,",
            "SecurityProtocol = SecurityProtocol.Plaintext,"),
        "Q2 idempotence off": ("EnableIdempotence = true,", "EnableIdempotence = false,"),
        "Q3 acknowledged by the leader alone": ("Acks = Acks.All,", "Acks = Acks.Leader,"),
        "Q4 TLS without a password accepted": (
            ".Validate(o => o.AllowPlaintext || (o.SaslUsername.Length > 0 && o.SaslPassword.Length > 0),", ".Validate(o => true,"),
        "Q5 the sender registered though Kafka is off": ('if (!section.GetValue("Enabled", false))', "if (section.Key.Length < 0)"),
        "Q6 the client's message size limit left unset": ("            MessageMaxBytes = OutboxSender.MaxMessageBytes,\n", ""),
        "Q7 keep-alives left off": ("settings.SocketKeepaliveEnable = true;", "settings.SocketKeepaliveEnable = false;"),
        "Q8 metadata kept past Azure's 240 s idle limit": ("settings.MetadataMaxAgeMs = 180_000;", "settings.MetadataMaxAgeMs = 900_000;"),
        "Q9 the broker not told the ack timeout": (
            "            RequestTimeoutMs = o.AckTimeoutSeconds * 1000, // how long the broker may take to acknowledge: the same wait\n", ""),
        "Q10 Event Hubs' settings never applied": ("        ForEventHubs(settings);\n", ""),
    }),
    "options": ("src/EdgeAgent/FileDrop/FileDropSetup.cs", "FileDropSetupTests", {
        "O4 a switched-off feed is still registered": (
            'if (!configuration.GetSection(section).GetValue("Enabled", true))', "if (section.Length < 0)"),
        "O1 time zone not checked": (
            "TimeZoneInfo.TryFindSystemTimeZoneById(o.StoreTimeZone, out _)", "o.StoreTimeZone.Length >= 0"),
        "O2 wait order not checked": (
            "o.UnterminatedAfterSeconds >= o.SettleSeconds", "o.UnterminatedAfterSeconds >= 0"),
        "O3 drop folder not checked": ("Directory.Exists(o.DropFolder)", "o.DropFolder.Length >= 0"),
    }),
    "worker": ("src/EdgeAgent/Worker.cs", "WorkerTests", {
        "W1 a failed poll stops the agent": (
            "catch (Exception e) when (!(e is OperationCanceledException && stoppingToken.IsCancellationRequested))",
            "catch (Exception e) when (e is OperationCanceledException)"),
        "W2 the worker never polls": ("                StartPolls(stoppingToken);\n", ""),
        "W3 a slow connector holds up the rest": (
            "                StartPolls(stoppingToken);\n",
            "                StartPolls(stoppingToken);\n                await Task.WhenAll(_running.Values).ConfigureAwait(false);\n"),
        "W4 a busy connector started again": (
            "if (_running.TryGetValue(connector, out var busy) && !busy.IsCompleted)",
            "if (_running.TryGetValue(connector, out var busy) && busy.IsCompleted && !busy.IsCompleted)"),
    }),
    "sensor-parser": ("src/EdgeAgent/Sensors/SensorCsvParser.cs", "SensorCsvParserTests", {
        "X1 another store's reading accepted": ("if (store != storeId) return", "if (store != storeId && store.Length < 0) return"),
        "X3 a conflicting value accepted": ("&& first.Value != value)", "&& first.Value != value && row < 0)"),
        "X4 key ignores the value": (
            "CsvFile.Sha256Hex(moment + CsvFile.LengthPrefixed(CsvFile.Canonical(value)))", "CsvFile.Sha256Hex(moment)"),
        "X5 key and conflict check ignore the time": (
            'CsvFile.LengthPrefixed(storeId, asset, metric, at.ToString("O", CultureInfo.InvariantCulture))',
            "CsvFile.LengthPrefixed(storeId, asset, metric)"),
        "X6 extreme values quarantined": (
            "is not a number\";\n",
            "is not a number\";\n        if (value > 15m || value < -10m) return \"out of range\";\n"),
        "X8 blank asset accepted": ("if (string.IsNullOrWhiteSpace(asset)) return", "if (asset.Length < 0) return"),
    }),
    # Shared by every source; the sensor tests exercise it.
    "timestamps": ("src/EdgeAgent/Timestamps.cs", "SensorCsvParserTests", {
        "X2 a time without a zone accepted": (
            "\"yyyy-MM-dd'T'HH:mm:ss'Z'\", ", "\"yyyy-MM-dd'T'HH:mm:ss\", \"yyyy-MM-dd'T'HH:mm:ss'Z'\", "),
        "X7 offset not converted to UTC": ("utc = at.ToUniversalTime();", "utc = at.ToOffset(at.Offset);"),
    }),
    "shift-mapper": ("src/EdgeAgent/Scheduling/Shift.cs", "ShiftMapperTests", {
        "F1 another store's shift accepted": ('if (Text("store_id") != storeId) return', "if (storeId.Length < 0) return"),
        "F2 key ignores the status": ("storeId, id!, employee!, role!, status, Iso(starts)", "storeId, id!, employee!, role!, Iso(starts)"),
        "F3 a shift ending before it starts accepted": (
            "if (ends <= starts || ends - starts > TimeSpan.FromHours(24))", "if (ends - starts > TimeSpan.FromHours(24))"),
        "F4 a number accepted where text belongs": (
            "value.ValueKind == JsonValueKind.String ? value.GetString() : null",
            "value.ValueKind == JsonValueKind.String ? value.GetString() : value.ToString()"),
        "F5 an unknown status accepted": ('if (status is not ("scheduled" or "cancelled")) return', "if (status is null) return"),
    }),
    "tokens": ("src/EdgeAgent/Scheduling/SchedulingTokens.cs", "SchedulingTokensTests", {
        "T1 a token never reused": ("&& _time.GetUtcNow() < _renewAt)", "&& _time.GetUtcNow() < DateTimeOffset.MinValue)"),
        "T2 no early renewal": ("_renewAt = _time.GetUtcNow() + lifetime - margin;", "_renewAt = _time.GetUtcNow() + lifetime + (margin - margin);"),
        "T3 a refused token handed out again": ("_token is not null && _token != rejected &&", "_token is not null &&"),
        "T4 a refused token request not failing closed": (
            "if (!response.IsSuccessStatusCode)\n            {\n                // The status",
            "if (!response.IsSuccessStatusCode && response.Content is null)\n            {\n                // The status"),
        "T5 no new token after a 401": (
            "if (response.StatusCode != HttpStatusCode.Unauthorized)",
            "if (response.StatusCode != HttpStatusCode.Unauthorized || request.Method == HttpMethod.Get)"),
        "T6 a second 401 retried again": (
            "        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);\n    }\n}",
            "        var again = await base.SendAsync(request, cancellationToken).ConfigureAwait(false);\n"
            "        if (again.StatusCode != HttpStatusCode.Unauthorized) return again;\n"
            "        again.Dispose();\n        return await base.SendAsync(request, cancellationToken).ConfigureAwait(false);\n    }\n}"),
    }),
    "scheduling": ("src/EdgeAgent/Scheduling/SchedulingConnector.cs", "SchedulingConnectorTests", {
        "H1 no lookback": ("var since = resuming ? _state.CursorSince : _state.Watermark - Lookback;",
                           "var since = resuming ? _state.CursorSince : _state.Watermark;"),
        "H2 the overlap stored again": (
            "if (_state.Recent.ContainsKey(shift.IdempotencyKey)) skipped++;\n            else shifts.Add(shift);", "shifts.Add(shift);"),
        "H3 the overlap quarantined again": (
            "if (_state.Recent.ContainsKey(key)) skipped++;\n                else bad.Add(", "bad.Add("),
        "H4 the old state saved with the page": (
            "Save(Advance(_state, page, last?.At), new SourceRead<Shift>(", "Save(_state, new SourceRead<Shift>("),
        "H12 the new state adopted even when saving fails": (
            "        _store.Save(JsonSerializer.Serialize(state), page);\n        _state = state;\n",
            "        _state = state;\n        _store.Save(JsonSerializer.Serialize(state), page);\n"),
        "H5 order not checked": (
            'throw new InvalidDataException("the scheduling API returned shifts out of (updated_at, shift_id) order");',
            "_ = previous;"),
        "H6 the cursor not saved at the page limit": ("Save(_state with { Cursor = cursor, CursorSince = since }, page: null);", "_ = cursor;"),
        "H7 a stale cursor never forgotten": ("Save(_state with { Cursor = null, CursorSince = null }, page: null);", "_ = e;"),
        "H8 polled on every tick": ("if (now < _nextPollAt)", "if (now < DateTimeOffset.MinValue)"),
        "H9 the same cursor followed again": ("if (next is not null && next == cursor)", "if (next is not null && next.Length < 0)"),
        "H10 watermark from the first shift, not the last": ("last = (shift.UpdatedAtUtc, shift.ShiftId);", "last ??= (shift.UpdatedAtUtc, shift.ShiftId);"),
        "H11 recent keys pruned too early": ("kv.Value < mark - Lookback", "kv.Value <= mark"),
        "H13 a bad item's content cut again": (
            "var content = items[i].GetRawText();",
            "var content = items[i].GetRawText()[..Math.Min(2000, items[i].GetRawText().Length)];"),
    }),
    "scheduling-setup": ("src/EdgeAgent/Scheduling/SchedulingSetup.cs", "SchedulingSetupTests", {
        "U1 plain http allowed": ("(o.AllowInsecureHttp && url.Scheme == Uri.UriSchemeHttp)", "url.Scheme == Uri.UriSchemeHttp"),
        "U2 a password in the URL allowed": ("UserInfo.Length: 0 }", "UserInfo.Length: >= 0 }"),
        "U3 no retries on the API client": ("AddResilience(api);                              // outer", "// outer"),
        "U4 no token on API requests": ("api.AddHttpMessageHandler<BearerTokenHandler>();", ""),
        "U5 no response size limit": ("client.MaxResponseContentBufferSize = o.MaxResponseBytes;", ""),
        "U6 redirects followed": ("AllowAutoRedirect = false", "AllowAutoRedirect = true"),
        "U7 startup fails without retry settings (found by tools/run_agent.py)": (
            "if (resilience.Exists()) client.AddStandardResilienceHandler(resilience);\n"
            "            else client.AddStandardResilienceHandler();",
            "client.AddStandardResilienceHandler(resilience);"),
        "U8 every timeout logged as an error again (found by tools/run_agent.py)": (
            "        services.Configure<TelemetryOptions>(o => o.SeverityProvider = TimeoutsAreWarnings);\n", ""),
    }),
    # Python targets name a pytest file instead of a test class.
    "scheduling-api": ("sim/scheduling_api.py", "sim/tests/test_scheduling.py", {
        "A1 expired tokens accepted": ("if expires <= self._clock():", "if expires < 0:"),
        "A2 keyset cursor repeats the last item": (
            '(s["updated_at"], s["shift_id"]) > after', '(s["updated_at"], s["shift_id"]) >= after'),
        "A3 rate limit never applied": (
            "if self._rate and not self._take_from_bucket():", "if self._rate < 0 and not self._take_from_bucket():"),
        "A4 store ID not checked (path traversal)": ("if STORE_ID.fullmatch(store_id) else None", "if store_id else None"),
        "A5 wrong secret accepted": ("if not ok:", "if ok is None:"),
        "A6 updated_since ignored": ('(since is None or s["updated_at"] >= since)', "True"),
        "A7 503 never injected": ("self._calls % self._fail_every == 0", "self._calls % self._fail_every < 0"),
    }),
    # The cloud service (ADR 013). Its tests start PostgreSQL in Docker. A target may name several
    # test classes, space-separated: a schema bug can be caught by the RLS, schema or store tests.
    # The answer key's integrity: what the alert evaluation grades against (ADR 004, ADR 014).
    "replay": ("sim/replay.py", "sim/tests/test_replay.py", {
        "P1 readings not held back a tick": (
            "readings_until = min([previous or clock, *(e.slot for e in due)])", "readings_until = clock"),
        "P2 the first burst not held back": (
            "readings_until = min([previous or clock, *(e.slot for e in due)])", "readings_until = previous or clock"),
        "P3 an export written a tick early": ("due = [e for e in pending if e.slot <= clock]", "due = [e for e in pending if e.slot <= clock + step]"),
        "P4 readings from the future": ("log.rows[end][0] <= until", "log.rows[end][0] <= until + timedelta(minutes=30)"),
        "P5 an export written in place": (
            "    partial = path.with_name(f\".{path.name}.partial\")\n    partial.write_bytes(data)\n    os.replace(partial, path)",
            "    path.write_bytes(data)"),
        "P6 the last readings never written": ("    while pending or any(log.written < len(log.rows) for log in logs):", "    while pending:"),
        "P7 a folder with files written into": (
            "if target.exists() and (not target.is_dir() or any(target.iterdir())):", "if target.exists() and not target.is_dir():"),
        "P8 an unknown file left out quietly": (
            "raise ReplayError(f\"{rel}: not a feed file (<store>/pos/pos_*_<YYYYMMDD_HHMM>.csv or <store>/sensors/cooler_*.csv)\")",
            "continue"),
        "P9 a log out of order replayed": ("if rows and at < rows[-1][0]:", "if False:"),
        "P10 a time without its zone read as local": ("if at.tzinfo is None:", "if False:"),
        "P11 the live folder inside the feeds accepted": (
            "    if target.resolve().is_relative_to(source.resolve()):", "    if False:"),
    }),
    "sim-generator": ("sim/run.py", "sim/tests/test_generator.py", {
        "G1 held-out draws taken from the base plan": (
            'variant = stream(seed, f"held-out:{store_id}") if held_out else None', "variant = plan if held_out else None"),
        "G2 defrosts as short as before": ("DEFROST_MINUTES_RANGE = (20, 40)", "DEFROST_MINUTES_RANGE = (7, 7)"),
        "G3 the zero-sales export keeps its sales": ("in_window = [] if slot == quiet_slot else [", "in_window = ["),
        "G4 two missing exports not in a row": ("skipped.append(slots[i + 1])", "skipped.append(slots[i + 2])"),
        "G5 a fault's peak taken from the whole day": (
            '"peak_c": round(max(v for _, v in window), 2),', '"peak_c": round(max(float(r["value"]) for r in readings), 2),'),
        "G6 a defrost inside a fault disclosed as benign": (
            "        excursions = [e for e in excursions if not (e.started_at < hi and lo < e.ended_at)]\n", ""),
        # ADR 015: the controller's defrost state and the stuck defrost.
        "G7 the stuck defrost changes the spent seeds": (
            'cause = variant.choice(causes + ["stuck_defrost"] if stuck_defrost else causes)',
            'cause = variant.choice(causes + ["stuck_defrost"])'),
        "G8 no defrost states in the feed": (
            "writer.writerows(sorted(readings + states, key=lambda r: r[\"timestamp\"]))", "writer.writerows(readings)"),
        "G9 the controller reports a stuck defrost ended on time": (
            "math.sin(math.pi * into / defrost_minutes), True", "math.sin(math.pi * into / defrost_minutes), minute < stuck_window[1]"),
        "G10 a stuck defrost labelled from its start": (
            "fault_start, fault_repair = stuck_window[1], stuck_window[2]", "fault_start, fault_repair = stuck_window[0], stuck_window[2]"),
    }),
    # The dashboard page (src/dashboard-web): "npm:test" runs its lint and Vitest, "npm:build" its build.
    "page-alerts": ("src/dashboard-web/src/alerts.ts", "npm:test", {
        "U1 what was there at opening marked new": ("      if (known !== null) nextFresh.add(key);", "      nextFresh.add(key);"),
        "U2 a key without when the evidence began": (
            "JSON.stringify([a.rule, a.assetId, a.evidenceFrom])", "JSON.stringify([a.rule, a.assetId])"),
        "U3 a text or infinite number shown as a number": (
            "typeof v === \"number\" && Number.isFinite(v) ? String(v)", "v !== undefined && v !== null ? String(v)"),
        "U4 the limit read from the wrong field": ('above ${num(a.detail, "limit_c")} °C for', 'above ${num(a.detail, "defrost_max_minutes")} °C for'),
        "U6 the agent's reason a file was not read left out": ('typeof reason === "string" && reason !== ""', 'typeof reason === "number"'),
        "U7 a cooler said back below its limit with nothing since": ('since: what === "cooled" ?', 'since: true ?'),
        "U8 an export that came but was not read called read": (
            'const read = arrived && text(a.since, "outcome") === "Processed";', "const read = arrived;"),
        "U9 a file not yet read said to be in the cloud": (
            '${read ? "" : " None of its rows are in the cloud."}', ""),
        "U10 nothing to check while the file is still unread": ("check: read ? \"\" : check,", "check: \"\","),
        "U11 completed rows counted from the alert, not the events": ('const rows = num(a.since, "rows");', 'const rows = num(a.detail, "quarantined");'),
        "U12 the advice asks for the file to be exported again": (
            '"again by itself, so the till need not export it again.",', '"again by itself; then export the file again.",'),
        "U13 what was there at opening popped up": ("const all = got.filter((a) => fresh.has(keyOf(a)));", "const all = [...got];"),
        "U14 more than three popped up": ("return { shown: all.slice(0, max),", "return { shown: all,"),
        "U15 the rest not counted": ("more: Math.max(0, all.length - max) };", "more: 0 };"),
        "U16 the oldest popped up first": ("return { shown: all.slice(0, max),", "return { shown: all.slice(-max).reverse(),"),
        "U17 the count missing from the tab's title": ("return fresh > 0 ? `(${fresh}) ${store} · StoreBridge`", "return fresh > 0 ? `${store} · StoreBridge`"),
        "U5 times in the machine's own zone": (
            'new Intl.DateTimeFormat("en-GB", { timeZone: "UTC", hour: "2-digit"', 'new Intl.DateTimeFormat("en-GB", { hour: "2-digit"'),
    }),
    "page-dashboard": ("src/dashboard-web/src/Dashboard.tsx", "npm:test", {
        "D2 a ring not re-read": ('if (panel === "alerts") readAlerts();', 'if (panel === "never") readAlerts();'),
        "D3 any panel's ring re-reads the alerts": ('if (panel === "alerts") readAlerts();', "readAlerts();"),
        "D4 no re-read after a reconnect": ("      connected: readAll,", "      connected: () => {},"),
        "D19 an events ring does not re-read the alerts, so what happened since never shows": (
            "          readAlerts(); // what has happened since an alert is read from the events\n", ""),
        "D20 what happened since not shown": ("<strong>Since then:</strong> {d.since}", "{null}"),
        "D11 an events ring does not re-read the coolers": ("          readCoolers();\n          readSales();\n", "          readSales();\n"),
        "D14 no reading on a timer, so a quiet agent never shows": (
            "const timer = setInterval(readHealth, HEALTH_EVERY_MS);", "const timer = setInterval(() => {}, HEALTH_EVERY_MS);"),
        "D13 an events ring does not re-read the data health": ("          readSales();\n          readHealth();\n        }", "          readSales();\n        }"),
        # Sales (item 6d).
        "D16 an events ring does not re-read the sales": ("          readCoolers();\n          readSales();\n          readHealth();", "          readCoolers();\n          readHealth();"),
        "D17 no sales read after a reconnect": ("      readSales();\n      readHealth();\n    };", "      readHealth();\n    };"),
        "D18 a failed sales read not said": ("failed: () => setSalesFailed(true),", "failed: () => {},"),
        "D5 the live connection left open": ("      clearInterval(timer);\n      void connection.stop();\n", "      clearInterval(timer);\n"),
        "D15 the health timer left running after the page closes": [
            ("    const timer = setInterval(readHealth, HEALTH_EVERY_MS);", "    setInterval(readHealth, HEALTH_EVERY_MS);"),
            ("      clearInterval(timer);\n      void connection.stop();\n", "      void connection.stop();\n")],
        "D6 a cut-off page never asks if the session ended": (
            'if (live !== "reconnecting" && live !== "offline") return;', 'if (live !== "never") return;'),
        "D7 a failed read empties the list": ("failed: () => setFailed(true),", "failed: () => { setFailed(true); setAlerts([]); },"),
        "D8 an unknown severity reaches the class": ('SEVERITIES.has(a.severity) ? a.severity : "other"', "a.severity"),
        "D9 a signed-out answer ignored": ("const leave = () => signedOut.current();", "const leave = () => {};"),
        "D10 event text set as HTML": ("<h3>{d.title}</h3>", "<h3 dangerouslySetInnerHTML={{ __html: d.title }} />"),
        # Pop-ups and the tab's title (Dec 3).
        "D21 a dismissed pop-up stays": ("    next.delete(key);\n", ""),
        "D22 the tab's title never counts": ("document.title = pageTitle(store, fresh.size);", "document.title = pageTitle(store, 0);"),
        "D23 the page's own title not back after sign-out": ("      document.title = before;\n", ""),
        "D24 the pop-ups not a live region": ('<div className="pop-ups" aria-live="polite">', '<div className="pop-ups">'),
        "D25 a pop-up's text set as HTML": (
            '<p className="pop-up-title">{d.title}</p>', '<p className="pop-up-title" dangerouslySetInnerHTML={{ __html: d.title }} />'),
        "D26 dismissing one pop-up dismisses them all": ("    const next = new Set(freshNow.current);\n", "    const next = new Set<string>();\n"),
    }),
    "page-latest": ("src/dashboard-web/src/latest.ts", "npm:test", {
        "D1 an older answer shown over a newer one": ("        if (n < shown) return;\n", ""),
        "D12 an old failure flagged over a newer answer": ("if (n >= shown) panel.failed();", "panel.failed();"),
    }),
    "page-coolers": ("src/dashboard-web/src/coolers.ts", "npm:test", {
        "K1 warm judged by the lowest, not the highest": ("temps.filter((b) => b.maxC >= limitC)", "temps.filter((b) => b.minC >= limitC)"),
        "K2 every defrost bucket counted as a defrost": ("if (b.defrosting && !c.buckets[i - 1]?.defrosting) defrosts++;", "if (b.defrosting) defrosts++;"),
        "K3 another cooler's alert drawn on this one": (
            'a.rule === "cooler_warm" && a.assetId === c.assetId', 'a.rule === "cooler_warm"'),
        "K4 the limit line at the wrong height": ("limitY: round(y(view.limitC)),", "limitY: round(y(view.limitC + 1)),"),
    }),
    "page-health": ("src/dashboard-web/src/health.ts", "npm:test", {
        "HL1 a log read again shown as read once": ("reads > n ? `", "false ? `"),
        "HL2 the cloud's refusals not listed": ("  for (const r of h.rejected) lines.push(", "  for (const r of [] as typeof h.rejected) lines.push("),
        "HL3 dead letters not listed": ("if (h.deadLettered > 0) lines.push(", "if (h.deadLettered > 1e9) lines.push("),
        "HL4 minutes shown as seconds": ("if (seconds < 120) return", "if (seconds < 7_200) return"),
        "HL5 a quiet agent never called overdue": ("if (quiet > OVERDUE_INTERVALS * a.everySeconds)", "if (quiet > 1e12)"),
        "HL6 a time zone that differs never said": ("if (a?.sameTimeZone !== false) return null;", "if (a?.sameTimeZone !== false || a) return null;"),
    }),
    "page-sales": ("src/dashboard-web/src/sales.ts", "npm:test", {
        "SL1 every half hour called a gap": ("    if (sold.has(t)) continue;\n", ""),
        "SL9 the hours the store was closed named": ("const end = Math.min(closes, Math.max(...sold));", "const end = Math.max(...sold);"),
        "SL10 the day's first export never named": ("for (let t = opens; t < end; t += step)", "for (let t = Math.min(...sold); t < end; t += step)"),
        "SL11 empty half hours in a row not joined": [
            ("    const last = out.at(-1);\n", ""),
            ("    if (last?.to === t) last.to = t + step;\n    else out.push(", "    out.push(")],
        "SL12 the closed hours not drawn": ("      { start: closes, end: to },\n", ""),
        "SL13 the day not named": ("`${dayName(s.day)}: ${money(", "`${money("),
        "SL2 the busiest by receipts, not by sales": ("(x.sales > b.sales ? x : b)", "(x.receipts > b.receipts ? x : b)"),
        "SL3 every empty stretch named": ("empty.slice(0, GAPS_NAMED)", "empty"),
        "SL4 a half hour it cannot read counted": (
            "    .filter((b) => Number.isFinite(Date.parse(b.at)) && finite(b.sales) && finite(b.cancelled) && finite(b.receipts))\n", ""),
        "SL5 a returned half hour drawn above zero": ("bottom = y(Math.min(0, b.sales))", "bottom = y(0)"),
        "SL6 an empty stretch drawn where it ends": ("({ x: round(x(g.from)), width:", "({ x: round(x(g.to)), width:"),
        "SL7 cancellations left out of the sentence": ('cancelled === 0 ? "nothing cancelled"', 'true ? "nothing cancelled"'),
        "SL8 a bar's title without its cancellations": ("(b.cancelled > 0 ? `; ${money(b.cancelled, s.currency)} cancelled` : \"\")", '""'),
    }),
    "page-signin": ("src/dashboard-web/src/SignIn.tsx", "npm:test", {
        "S1 the typed store trusted over the server's": ("if (session) onSignedIn(session);", "if (session) onSignedIn(store.trim());"),
        "S2 the key kept after a refusal": ('    setKey("");\n', ""),
        "S3 every refusal called a wrong key": ("setMessage(MESSAGES[result]);", "setMessage(MESSAGES.refused);"),
    }),
    "page-api": ("src/dashboard-web/src/api.ts", "npm:test", {
        "I1 too many tries read as a wrong key": ('r.status === 429 ? "too-many"', 'r.status === 429 ? "refused"'),
        "I2 a signed-out session read as an error": ("    if (r.status === 401) return null;\n", ""),
        "I3 the store put in the address unescaped": ("${encodeURIComponent(store)}/alerts", "${store}/alerts"),
        "I5 the store put in the coolers' address unescaped": ("${encodeURIComponent(store)}/coolers", "${store}/coolers"),
        "I7 the store put in the health address unescaped": ("${encodeURIComponent(store)}/health", "${store}/health"),
        "I8 a refused health read taken as an error": (
            '    if (r.status === 401) return "signed-out";\n    if (!r.ok) throw new Error(`health:', '    if (!r.ok) throw new Error(`health:'),
        "I9 the store put in the sales address unescaped": ("${encodeURIComponent(store)}/sales", "${store}/sales"),
        "I10 a refused sales read taken as an error": (
            '    if (r.status === 401) return "signed-out";\n    if (!r.ok) throw new Error(`sales:', '    if (!r.ok) throw new Error(`sales:'),
        "I11 any answer taken as sales": ("!Array.isArray((body as { buckets?: unknown }).buckets)", "false"),
        "I4 a refused read taken as an error, not a sign-out": (
            '    if (r.status === 401) return "signed-out";\n    if (!r.ok) throw new Error(`alerts:', '    if (!r.ok) throw new Error(`alerts:'),
        "I6 a refused coolers read taken as an error": (
            '    if (r.status === 401) return "signed-out";\n    if (!r.ok) throw new Error(`coolers:', '    if (!r.ok) throw new Error(`coolers:'),
    }),
    "page-live": ("src/dashboard-web/src/live.ts", "npm:test", {
        "V1 no re-read after a reconnect": ('    state("live");\n    connected();\n  });', '    state("live");\n  });'),
        "V2 a failed first start never tried again": (
            "        if (!stopped) timer = setTimeout(() => start(failures + 1), retryDelay(failures));", "        void failures;"),
        "V3 anything the server sends passed on as a panel": ('if (typeof panel === "string") changed(panel);', "changed(panel as string);"),
        "V4 retries every second for ever": ("Math.min(30_000, 1_000 * 2 ** failures)", "1_000"),
    }),
    "page-build": ("src/dashboard-web/vite.config.ts", "npm:build", {
        "B1 source maps shipped": ("    sourcemap: false,", "    sourcemap: true,"),
    }),
    "page-check": ("src/dashboard-web/scripts/check-build.mjs", "npm:test", {
        "B2 the check blind to .map files": ('  ...files.filter((f) => f.endsWith(".map")).map((f) => `a source map: ${f}`),\n', ""),
    }),
    "cloud-envelope": ("src/CloudService/Ingest/Envelope.cs", "EnvelopeTests", {
        "E1 StoreId not checked against the Kafka key": ("if (storeId != storeKey)", "if (storeId == null)"),
        "E2 a property named twice allowed": ("AllowDuplicateProperties = false", "AllowDuplicateProperties = true"),
        "E3 any envelope version read": ("if (number != Version)", "if (number < 0)"),
        "E4 Data.StoreId not compared": (
            "(dataStore.ValueKind != JsonValueKind.String || dataStore.GetString() != storeId)",
            "(dataStore.ValueKind != JsonValueKind.String)"),
        "E5 a time with no offset accepted": ("\n            && (s[^1] == 'Z' || (s[^6] is '+' or '-' && s[^3] == ':'))", ""),
        "E6 control characters allowed in IDs": (" && !id.Any(char.IsControl)", ""),
        "E7 the reason quotes the message": (
            '$"not valid JSON (line {e.LineNumber + 1}, byte {e.BytePositionInLine + 1})"',
            '$"not valid JSON (byte {e.BytePositionInLine + 1}): {Encoding.UTF8.GetString(value)}"'),
    }),
    "cloud-store": ("src/CloudService/Storage/EventStore.cs", "EventStoreTests", {
        "D1 a message read again counted as a repeat": (
            "if (first.Topic == m.Topic && first.Partition == m.Partition && first.Offset == m.Offset)", "if (first.Topic.Length < 0)"),
        "D2 different content taken for a repeat": ("if (first.Sha256.AsSpan().SequenceEqual(sha))", "if (sha.Length > 0)"),
        "D3 no one-at-a-time retry": ("catch (PostgresException e) when (MayBeOneMessage(e))", "catch (PostgresException e) when (e.SqlState == \"none\")"),
        "D4 the retry rejects every message": (
            "total += await InOneTransaction([one], ct).ConfigureAwait(false);",
            "total += await InOneTransaction([one with { Reason = \"refused\" }], ct).ConfigureAwait(false);"),
        "D5 the hash taken of the key": ("SHA256.HashData(m.Value ?? [])", "SHA256.HashData(m.Key ?? [])"),
        "Q1 a stored batch tells the dashboard nothing": (
            "        await Changes.NotifyAsync(transaction, Changes.Events, changed, ct).ConfigureAwait(false);\n", ""),
        "Q2 a batch read again rings the page": ("if (stored.Stored > 0)", "if (stored.Stored + stored.ReRead > 0)"),
        "D6 a rejected message stored cut": ("m.Topic, m.Partition, m.Offset, storeId, key, reason, m.Value ?? [], sha",
                                             "m.Topic, m.Partition, m.Offset, storeId, key, reason, (m.Value ?? []).Take(16).ToArray(), sha"),
        "D7 a refused message loses its store and key": (
            "envelope?.StoreId ?? EnvelopeReader.StoreIdOf(m.Key), envelope?.Key,", "EnvelopeReader.StoreIdOf(m.Key), null,"),
    }),
    "cloud-schema": ("src/CloudService/Storage/Schema/001_events.sql", "RowLevelSecurityTests SchemaTests EventStoreTests", {
        "S1 the reader sees every store's events": (
            "ON events   FOR SELECT TO storebridge_reader\n  USING (store_id = current_setting('storebridge.store_id', true));",
            "ON events   FOR SELECT TO storebridge_reader\n  USING (true);"),
        "S2 row-level security not forced on events": ("ALTER TABLE events   FORCE ROW LEVEL SECURITY;\n", ""),
        "S3 row-level security off on rejected": ("ALTER TABLE rejected ENABLE ROW LEVEL SECURITY;\n", ""),
        "S4 the consumer may change and delete rows": (
            "GRANT SELECT, INSERT ON events, repeats, rejected TO storebridge_ingest;",
            "GRANT SELECT, INSERT, UPDATE, DELETE ON events, repeats, rejected TO storebridge_ingest;"),
        "S5 the key unique on its own": ("  PRIMARY KEY (store_id, key),\n", "  PRIMARY KEY (key),\n  UNIQUE (store_id, key),\n"),
        "S6 no store set is an error, not an empty answer": (
            "ON repeats  FOR SELECT TO storebridge_reader\n  USING (store_id = current_setting('storebridge.store_id', true));",
            "ON repeats  FOR SELECT TO storebridge_reader\n  USING (store_id = current_setting('storebridge.store_id'));"),
    }),
    "cloud-schema-alerts": ("src/CloudService/Storage/Schema/002_alerts.sql", "AlertRulesTests DashboardTests", {
        "S7 the reader sees every store's alerts": (
            "FOR SELECT TO storebridge_reader\n    USING (store_id = current_setting('storebridge.store_id', true));",
            "FOR SELECT TO storebridge_reader\n    USING (true);"),
    }),
    "cloud-schema-code": ("src/CloudService/Storage/Schema.cs", "SchemaTests RowLevelSecurityTests DashboardTests", {
        "C1 the store kept for the whole session": (
            "\"SELECT set_config('storebridge.store_id', $1, true)\"", "\"SELECT set_config('storebridge.store_id', $1, false)\""),
        "C2 a superuser login accepted": (
            "            if (row.GetBoolean(1))\n", "            if (row.GetBoolean(1) && row.GetString(0) == \"nobody\")\n"),
        "C3 a newer schema not refused": ("if (current > Version)", "if (current > Version + 100)"),
        "C4 an older schema accepted at startup": ("if (found != Version)", "if (found > Version)"),
        "C5 short passwords accepted": ("password.Length < MinPasswordLength", "password.Length < 1"),
        "C6 the dashboard starts as any role": (
            "if (role is not null && row.GetString(0) != role)", "if (role is not null && row.GetString(0) == \"nobody\")"),
    }),
    # The dashboard's server (ADR 016): the store check, the cookie, the limits, the startup checks.
    "cloud-dashboard": ("src/CloudService/Dashboard/DashboardApp.cs", "DashboardTests", {
        "W1 another store's address served": (
            "return session is not null && asked == session ?", "return session is not null ?"),
        "W2 the address's store read (BOLA)": [
            ("return session is not null && asked == session ?", "return session is not null ?"),
            ("store.MapGet(\"/alerts\", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>\n"
             "            Results.Ok(await reader.AlertsAsync(StoreOf(user)!, ct).ConfigureAwait(false)));",
             "store.MapGet(\"/alerts\", async (string storeId, StoreReader reader, CancellationToken ct) =>\n"
             "            Results.Ok(await reader.AlertsAsync(storeId, ct).ConfigureAwait(false)));")],
        "W3 store URLs open without a session": ("app.MapGroup(StoreRoutes).RequireAuthorization()", "app.MapGroup(StoreRoutes)"),
        "W4 a redirect instead of 401": (
            "                cookie.Events.OnRedirectToLogin = c => Status(c.Response, StatusCodes.Status401Unauthorized);\n", ""),
        "W5 the limiter answers 503": (
            "            limiter.RejectionStatusCode = StatusCodes.Status429TooManyRequests; // the default is 503\n", ""),
        "W6 sign-in tries not limited": (
            "api.MapPost(\"/session\", SignInAsync).RequireRateLimiting(SignInLimit);", "api.MapPost(\"/session\", SignInAsync);"),
        "W7 store URLs not limited": (".RequireRateLimiting(ApiLimit).AddEndpointFilter(", ".AddEndpointFilter("),
        "W8 the cookie readable by script": ("cookie.Cookie.HttpOnly = true;", "cookie.Cookie.HttpOnly = false;"),
        "W9 the cookie sent from other sites' links": ("SameSiteMode.Strict", "SameSiteMode.Lax"),
        "W10 the cookie sent without TLS as shipped": (
            "CookieSecurePolicy.SameAsRequest : CookieSecurePolicy.Always", "CookieSecurePolicy.SameAsRequest : CookieSecurePolicy.SameAsRequest"),
        "W11 any key opens a known store": (
            "if (!(CryptographicOperations.FixedTimeEquals(given, expected) && known))", "if (!known)"),
        "W12 no store keys accepted": (".Validate(o => o.StoreKeys.Count > 0,", ".Validate(o => true,"),
        "W13 short store keys accepted": ("k.Value.Length >= Schema.MinPasswordLength", "k.Value.Length >= 1"),
        "W14 the dashboard starts as any role": ("Schema.ReaderRole, ct)", "null, ct)"),
        "W15 API answers cached": ("                http.Response.Headers.CacheControl = \"no-store\";", "                _ = http;"),
        "W16 no nosniff": ("http.Response.Headers.XContentTypeOptions = \"nosniff\";", "_ = http.Response;"),
        "W17 a restart signs everyone out": (
            ".PersistKeysToFileSystem(new DirectoryInfo(keys));",
            ".PersistKeysToFileSystem(new DirectoryInfo(Path.Combine(keys, Guid.NewGuid().ToString(\"N\"))));"),
        "W18 a session used all day never ends": ("cookie.SlidingExpiration = false;", "cookie.SlidingExpiration = true;"),
        "W19 a session lasts a day, not a shift": (
            "cookie.ExpireTimeSpan = TimeSpan.FromHours(dashboard.Value.SessionHours);", "cookie.ExpireTimeSpan = TimeSpan.FromHours(24);"),
        # The live hub (item 6a2).
        "W20 the hub open without a session": (
            "}).RequireAuthorization().RequireRateLimiting(ApiLimit);", "}).RequireRateLimiting(ApiLimit);"),
        "W21 the hub not limited": ("}).RequireAuthorization().RequireRateLimiting(ApiLimit);", "}).RequireAuthorization();"),
        "W22 any origin accepted": ("if (http.Request.Headers.Origin.Count > 0 &&", "if (http.Request.Headers.Origin.Count > 1000 &&"),
        "W23 an origin matched by how it starts": (
            "string.Equals(uri.Authority, request.Host.Value, StringComparison.OrdinalIgnoreCase)",
            "uri.Authority.StartsWith(request.Host.Value!, StringComparison.OrdinalIgnoreCase)"),
        "W24 long polling offered too": (
            "hub.Transports = HttpTransportType.WebSockets;", "hub.Transports = HttpTransportType.WebSockets | HttpTransportType.LongPolling;"),
        "W25 a live connection outlives its session": (
            "hub.CloseOnAuthenticationExpiration = true;", "hub.CloseOnAuthenticationExpiration = false;"),
        # The page (item 6a3).
        "W26 no content security policy": ("            http.Response.Headers.ContentSecurityPolicy = ContentSecurityPolicy;\n", ""),
        "W27 inline scripts allowed": ("\"default-src 'none'; script-src 'self'; ", "\"default-src 'none'; script-src 'self' 'unsafe-inline'; "),
        "W28 a source map in the folder served": ("        types.Mappings.Remove(\".map\");\n", ""),
        "W29 the page itself cached": ('f.File.Name == "index.html" ? "no-cache"', 'f.File.Name == "index.html" ? "max-age=3600"'),
        "W30 a page folder with no page accepted": (
            'if (page.Length > 0 && !File.Exists(Path.Combine(page, "index.html")))', "if (page.Length > 0 && page.Length < 0)"),
        "W31 the address sent to other sites": ('            http.Response.Headers["Referrer-Policy"] = "no-referrer"; // no store\'s address leaks to another site\n', ""),
        # Sales (item 6d).
        "W32 the sales not served": (
            '        store.MapGet("/sales", async (ClaimsPrincipal user, StoreReader reader, CancellationToken ct) =>\n'
            '            Results.Ok(await reader.SalesAsync(StoreOf(user)!, ct).ConfigureAwait(false)));\n', ""),
        "W33 the currency setting ignored": ("limit, o.Currency, TradingHours.Parse(", 'limit, "GBP", TradingHours.Parse('),
        "W34 hours that cannot be read accepted at start": (
            "            .Validate(o => TradingHours.Parse(o.StoreTimeZone, o.Opens, o.Closes, out _) is not null,\n", "            .Validate(o => true,\n"),
    }),
    "cloud-dashboard-options": ("src/CloudService/Dashboard/DashboardOptions.cs", "DashboardTests", {
        "O1 any currency accepted": ('    [RegularExpression("^[A-Z]{3}$")]\n', ""),
    }),
    "cloud-trading-hours": ("src/CloudService/Dashboard/TradingHours.cs", "DashboardTests", {
        "T1 the day by UTC's date, not the store's": ("DateOnly.FromDateTime(TimeZoneInfo.ConvertTime(at, Zone).DateTime)", "DateOnly.FromDateTime(at.UtcDateTime)"),
        "T2 a time off the half hour accepted": ("&& m is 0 or 30 &&", "&& m < 60 &&"),
        "T3 closing before opening accepted": ("if (close <= open)", "if (close < TimeSpan.Zero)"),
        "T4 a time past 24:00 accepted": ("(h < 24 || (h == 24 && m == 0))", "h <= 24"),
        "T5 an unknown time zone taken as UTC": (
            "|| !TimeZoneInfo.TryFindSystemTimeZoneById(zone, out var tz))",
            "|| !(TimeZoneInfo.TryFindSystemTimeZoneById(zone, out var tz) || (tz = TimeZoneInfo.Utc) is not null))"),
        "T6 a time the clock skipped not moved on": ("while (Zone.IsInvalidTime(local))", "while (false && Zone.IsInvalidTime(local))"),
    }),
    "cloud-changes": ("src/CloudService/Storage/Changes.cs", "ChangesTests AlertRulesTests", {
        "C1 any panel read": ("|| !Panels.Contains(p) ||", "||"),
        "C2 any text read as a store": (" || !EnvelopeReader.IsId(s))", ")"),
        "C3 a single store not told": ("if (stores.Count == 0)", "if (stores.Count <= 1)"),
        "C4 panel and store swapped": ("pg_notify($1, $2 || ' ' || s)", "pg_notify($1, s || ' ' || $2)"),
    }),
    "cloud-listener": ("src/CloudService/Dashboard/ChangeListener.cs", "DashboardTests", {
        "L1 no ring after a reconnect": (
            "                    foreach (var panel in Changes.Panels)\n"
            "                    {\n"
            "                        await hub.Clients.All.SendAsync(StoreHub.Changed, panel, ct).ConfigureAwait(false);\n"
            "                    }\n", ""),
        "L2 every notice rings at once": ("                await Task.Delay(PushEvery, time, ct).ConfigureAwait(false);\n", ""),
        "L3 a notice rings every store": (
            "await hub.Clients.Group(StoreHub.Group(store)).SendAsync(", "await hub.Clients.All.SendAsync("),
        "L4 a lost connection ends the listening": (
            "catch (NpgsqlException e) when (!ct.IsCancellationRequested)", "catch (NpgsqlException e) when (ct.IsCancellationRequested)"),
        "L5 the listener holds a transaction open": (
            "                    failures = 0;\n",
            "                    failures = 0;\n"
            "                    await using (var begin = new NpgsqlCommand(\"BEGIN\", connection)) { await begin.ExecuteNonQueryAsync(ct).ConfigureAwait(false); }\n"),
    }),
    "cloud-hub": ("src/CloudService/Dashboard/StoreHub.cs", "DashboardTests", {
        "H1 a page may join any store": (
            "    public static string Group(string store)",
            "    public Task Join(string store) => Groups.AddToGroupAsync(Context.ConnectionId, Group(store));\n\n"
            "    public static string Group(string store)"),
        "H2 every page in one group": (
            "Groups.AddToGroupAsync(Context.ConnectionId, Group(store), Context.ConnectionAborted)",
            "Groups.AddToGroupAsync(Context.ConnectionId, Group(\"all\"), Context.ConnectionAborted)"),
    }),
    "cloud-store-reader": ("src/CloudService/Dashboard/StoreReader.cs", "DashboardTests", {
        "R1 a read not scoped to a store": ("        await StoreScope.EnterAsync(tx, storeId, ct).ConfigureAwait(false);\n", ""),
        "R2 no cap on alerts": ("LIMIT $1", "LIMIT $1 * 10"),
        "R3 oldest first": ("ORDER BY created_at DESC, raised_at DESC", "ORDER BY created_at, raised_at DESC"),
        "R4 by event time, so a late arrival drops out": (
            "ORDER BY created_at DESC, raised_at DESC", "ORDER BY raised_at DESC, created_at DESC"),
        "R5 a bucket's average, so a spike is smoothed away": (
            "max(r.value) FILTER (WHERE r.metric = 'air_temperature_c')", "avg(r.value) FILTER (WHERE r.metric = 'air_temperature_c')"),
        "R6 reported defrosts not shown": ("coalesce(bool_or(r.value = 1) FILTER", "coalesce(bool_or(false) FILTER"),
        "R7 every reading, not the last 24 hours": ("WHERE r.at > c.latest - make_interval(hours => $1)", "WHERE $1 > 0"),
        "R9 a row stored in parts counted once a part": (
            "count(*) FILTER (WHERE type = 'Quarantined' AND coalesce(data->>'Part', '1') = '1')::int", "count(*) FILTER (WHERE type = 'Quarantined')::int"),
        "R10 every day, not the last 24 hours": ('const string Recent = "received_at > now() - make_interval(hours => $1)";', 'const string Recent = "$1 > 0";'),
        "R11 a log read again counted as more files": ("count(DISTINCT source)::int, count(*)::int", "count(*)::int, count(*)::int"),
        "R12 file receipts and quarantine notes counted as records": (
            "count(*) FILTER (WHERE type NOT IN ('FileReceived', 'Quarantined', 'Resolved', 'DeadLettered'))::int", "count(*)::int"),
        "R13 a row's content in its reason": (
            "left(coalesce(data->>'Reason', '?'), 200)", "left(coalesce(data->>'Reason', '?') || ' ' || coalesce(data->>'Content', ''), 200)"),
        "R14 the agent's oldest word shown, not its latest": ("ORDER BY received_at DESC, key DESC LIMIT 1", "ORDER BY received_at, key LIMIT 1"),
        "R15 the agent's statuses counted as a feed": ("FROM events WHERE {Recent} AND type <> 'AgentStatus'", "FROM events WHERE {Recent}"),
        # Sales (item 6d).
        "R16 sales by when they arrived, not when they happened": (
            "SELECT occurred_at AS at, data->>'Invoice' AS invoice,", "SELECT received_at AS at, data->>'Invoice' AS invoice,"),
        "R17 cancellations added to the sales": ("coalesce(sum(amount) FILTER (WHERE NOT cancellation), 0),", "coalesce(sum(amount), 0),"),
        "R18 receipts counted by line": ("count(DISTINCT invoice) FILTER", "count(invoice) FILTER"),
        "R19 every day, not the latest trading day": ("WHERE at >= $1 AND at < $2", "WHERE $1 < $2"),
        "R20 a price that is not a number reaches the cast": (
            "CASE WHEN jsonb_typeof(data->'Quantity') = 'number' AND jsonb_typeof(data->'UnitPrice') = 'number'", "CASE WHEN true"),
        "R21 bars that are not the exports' half hours": ("public const int SalesBucketMinutes = 30;", "public const int SalesBucketMinutes = 5;"),
        # What happened since an alert, from the events (2026-12-02).
        "S1 a cooler back below its limit at any reading": (
            "THEN (e.data->'Value')::numeric END) < $2", "THEN (e.data->'Value')::numeric END) < $2 + 100"),
        "S2 a reading before the alert counted": (" AND e.occurred_at > a.raised_at\n", "\n"),
        "S3 another cooler's reading counted": ("AND e.data->>'AssetId' = a.asset_id AND e.data->>'Metric'", "AND e.data->>'Metric'"),
        "S4 a defrost state read as a temperature": (
            "AND e.data->>'AssetId' = a.asset_id AND e.data->>'Metric' = 'air_temperature_c'\n", "AND e.data->>'AssetId' = a.asset_id\n"),
        "S5 any file counted as the missing export": ("AND e.source = a.detail->>'file'", "AND e.source LIKE 'pos%'"),
        "S6 a read before the refusal counted": (
            "AND e.data->>'Outcome' = 'Processed' AND e.stored_at > a.evidence_from", "AND e.data->>'Outcome' = 'Processed'"),
        "S7 a later refusal counted as read": ("AND e.data->>'Outcome' = 'Processed' AND e.stored_at", "AND e.stored_at"),
        "S8 another file's completed rows counted": (
            "AND e.type = 'Resolved' AND e.source = a.asset_id", "AND e.type = 'Resolved'"),
        "S9 what happened since not sent": ("                since?.RootElement.Clone()));", "                null));"),
        "R22 the currency not given": ("return new SalesView(currency, SalesBucketMinutes, day,", 'return new SalesView("GBP", SalesBucketMinutes, day,'),
        "R23 half hours on UTC's clock, not the store's": (
            "SELECT date_bin(make_interval(mins => $3), at, $1) AS bucket,", "SELECT date_bin(make_interval(mins => $3), at, timestamptz '2000-01-01') AS bucket,"),
        "R24 the chart not widened to a sale before opening": ("var from = buckets[0].At < opens ? buckets[0].At : opens;", "var from = opens;"),
        # The agent's time zone against the dashboard's (ADR 018).
        "R25 another time zone called the same": ("&& (theirs.Id == hours.Zone.Id || theirs.HasSameRules(hours.Zone));", "&& theirs is not null;"),
        "R27 the agent's time zone not passed on": ("r.IsDBNull(5) ? null : r.GetString(5), r.IsDBNull(5) ? null : SameClock", "null, r.IsDBNull(5) ? null : SameClock"),
        "R8 a value that is not a number reaches the cast": (
            "CASE WHEN jsonb_typeof(data->'Value') = 'number' THEN (data->'Value')::numeric END AS value", "(data->'Value')::numeric AS value"),
    }),
    "cloud-consumer": ("src/CloudService/Ingest/EventConsumer.cs", "EventConsumerTests", {
        "N1 marked done before it is stored": [
            ("            _source.Done(batch);\n", ""),
            ("                outcome = await _store.StoreAsync(", "                _source.Done(batch);\n                outcome = await _store.StoreAsync(")],
        "N2 a failed batch skipped": (
            "await Task.Delay(pause, _time, stoppingToken).ConfigureAwait(false);\n                continue;", "_source.Done(batch);\n                return;"),
        "N3 not closed on stop": ("            _source.Close();\n", ""),
        "N8 a stop cuts the rules short": ("stoppingToken.Register(() => rules.CancelAfter(RulesOnStop));", "stoppingToken.Register(rules.Cancel);"),
        "N9 rules that hang hold up a stop": ("stoppingToken.Register(() => rules.CancelAfter(RulesOnStop));", "stoppingToken.Register(() => { });"),
        "N10 the rules' time not logged": ("_time.GetElapsedTime(started).TotalMilliseconds, raised.Count);", "0, raised.Count);"),
        "N11 a new alert not logged": ("            foreach (var a in raised)\n", "            foreach (var a in raised.Take(0))\n"),
        "N12 a file's line break reaches the log": ("Printable(a.AssetId)", "a.AssetId"),
        "N13 a stop that cuts the rules off says nothing": (
            "catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)\n        {\n            _logger.LogWarning(",
            "catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested)\n        {\n            _logger.LogWarning("),
        "N4 a turn may run on the thread that ended a pause": ("                await Task.Yield();\n", ""),
        "N5 the rules not run at startup": ("for (var first = true;", "for (var first = false;"),
        "N6 a failed run forgets what was due": (
            "        catch (NpgsqlException e) when (!rules.IsCancellationRequested)\n        {\n            _logger.LogWarning(\"Alert rules",
            "        catch (NpgsqlException e) when (!rules.IsCancellationRequested)\n        {\n            _rulesDueEverywhere = false;\n            _rulesDue.Clear();\n            _logger.LogWarning(\"Alert rules"),
        "N7 a failed rule stops the consumer": (
            "        catch (NpgsqlException e) when (!rules.IsCancellationRequested)\n        {\n            _logger.LogWarning(\"Alert rules",
            "        catch (NpgsqlException e) when (rules.IsCancellationRequested)\n        {\n            _logger.LogWarning(\"Alert rules"),
    }),
    "cloud-rules": ("src/CloudService/Alerts/AlertRules.cs", "AlertRulesTests", {
        "A1 warm means above the limit, not at it": (">= $2 AS warm", "> $2 AS warm"),
        "A24 the agent's reason a file was not read left out": ("'connector', connector, 'reason', left(data->>'Detail', 200))", "'connector', connector)"),
        "A2 a minute more than N needed": (
            "), interval '0') >= make_interval(mins => $3::int)", "), interval '0') > make_interval(mins => $3::int)"),
        "A3 a cold reading does not start the count again": ("count(*) FILTER (WHERE NOT warm)", "count(*) FILTER (WHERE false)"),
        "A4 a value that is not a number reaches the cast": (
            "(CASE WHEN jsonb_typeof(data->'Value') = 'number' THEN (data->'Value')::numeric END) >= $2", "(data->'Value')::numeric >= $2"),
        "A5 the clock follows a sale stamped 2099": ("AND occurred_at <= received_at + interval '1 hour'\n", "\n"),
        "A6 every day with an event checked, however old": (
            " AND e.occurred_at BETWEEN c.now - interval '1 day' AND c.now", ""),
        "A7 no sales read as a missing export": ("AND e.type = 'FileReceived' AND e.source = s.file", "AND e.type = 'PosLine' AND e.source = s.file"),
        "A8 the grace ignored": ("WHERE s.slot + make_interval(mins => $5::int) <= s.now", "WHERE s.slot <= s.now"),
        "A9 a 12-hour clock in the file name": ("'YYYYMMDD_HH24MI'", "'YYYYMMDD_HHMI'"),
        "A10 an alert stored twice": (" ON CONFLICT DO NOTHING RETURNING store_id, rule,", " RETURNING store_id, rule,"),
        # The defrosts the controller reports (ADR 015).
        "A11 reported defrosts ignored": ("            WHERE defrosting\n", "            WHERE false\n"),
        "A12 a defrost that never ends excused for ever": (
            "least(ended, started + make_interval(mins => $4::int)) AS ended", "ended"),
        "A13 each repeated 1 starts the defrost again": ("WHERE before IS DISTINCT FROM state", "WHERE true"),
        "A14 a 2 read as the end of a defrost": ("FROM states WHERE state IN (0, 1)) s", "FROM states WHERE state IS NOT NULL) s"),
        "A15 a defrost before the run excused in full": ("greatest(d.started, s.evidence_from)", "d.started"),
        "A16 a reading inside a defrost excuses all of it": ("sum(least(d.ended, r.at) - ", "sum(d.ended - "),
        "A17 one cooler's defrost excuses its neighbour": (
            "WHERE d.store_id = r.store_id AND d.asset_id = r.asset_id AND", "WHERE d.store_id = r.store_id AND"),
        # Files that came but were not read, and rows set aside.
        "A18 a rejected file (a renamed column) raises nothing": (
            "IN ('Rejected', 'TooLarge', 'Refused', 'Empty')", "IN ('TooLarge', 'Refused', 'Empty')"),
        "A19 a duplicate file alerted": (
            "IN ('Rejected', 'TooLarge', 'Refused', 'Empty')", "IN ('Rejected', 'TooLarge', 'Refused', 'Empty', 'Duplicate')"),
        "A20 quarantined rows raise nothing": ("(data->'Quarantined')::numeric END) > 0", "(data->'Quarantined')::numeric END) > 1000000"),
        "A21 the file rules never run": ("        yield return (FileNotReadSql, Stores);\n", ""),
        # The notice to the dashboard (ADR 016).
        "A22 no notice for a new alert": (
            "        await Changes.NotifyAsync(tx, Changes.Alerts, raised.Select(a => a.StoreId).ToHashSet(StringComparer.Ordinal), ct).ConfigureAwait(false);\n", ""),
        "A23 a notice for every store checked, new alert or not": (
            "Changes.NotifyAsync(tx, Changes.Alerts, raised.Select(a => a.StoreId).ToHashSet(StringComparer.Ordinal), ct)",
            "Changes.NotifyAsync(tx, Changes.Alerts, stores ?? raised.Select(a => a.StoreId).ToHashSet(StringComparer.Ordinal), ct)"),
        # What the rules return is what they stored: the consumer logs each (2026-12-02).
        "A25 the alert read back with its times swapped": (
            "row.GetFieldValue<DateTimeOffset>(3), row.GetFieldValue<DateTimeOffset>(4), row.GetString(5)",
            "row.GetFieldValue<DateTimeOffset>(4), row.GetFieldValue<DateTimeOffset>(3), row.GetString(5)"),
        "A26 the alerts returned are not the ones stored": (
            "RETURNING store_id, rule, asset_id, evidence_from, raised_at,", "RETURNING store_id, rule, asset_id, raised_at, evidence_from,"),
    }),
    "cloud-kafka": ("src/CloudService/Ingest/KafkaSource.cs", "KafkaSettingsTests", {
        "K1 Kafka's automatic store left on": ("EnableAutoOffsetStore = false,", "EnableAutoOffsetStore = true,"),
        "K2 a new group starts at the newest message": ("AutoOffsetReset = AutoOffsetReset.Earliest,", "AutoOffsetReset = AutoOffsetReset.Latest,"),
        "K3 plain Kafka always": (
            "SecurityProtocol = o.AllowPlaintext ? SecurityProtocol.Plaintext : SecurityProtocol.SaslSsl,", "SecurityProtocol = SecurityProtocol.Plaintext,"),
        "K4 keep-alives left off": ("SocketKeepaliveEnable = true,", "SocketKeepaliveEnable = false,"),
        "K5 metadata kept past Azure's 240 s idle limit": ("MetadataMaxAgeMs = 180_000,", "MetadataMaxAgeMs = 900_000,"),
        "K6 librdkafka's 45 s session timeout": ("SessionTimeoutMs = 30_000,", "SessionTimeoutMs = 45_000,"),
    }),
    # Tracing (ADR 020): each file's trace from its read to its alert.
    "trace-outbox": ("src/EdgeAgent/Storage/Outbox.cs", "TracingTests OutboxTests", {
        "TR1 events saved without their read's trace": (
            '_command.Parameters.AddWithValue("$trace", (object?)Tracing.CurrentTraceParent ?? DBNull.Value);',
            '_command.Parameters.AddWithValue("$trace", DBNull.Value);'),
        "TR2 a stored event's trace may be changed": ("stored_at, trace ON events", "stored_at ON events"),
        "TR3 events read back for sending without their trace": ("reader.IsDBNull(7) ? null : reader.GetString(7)", "null"),
    }),
    "trace-connector": ("src/EdgeAgent/FileDrop/FileDropConnector.cs", "TracingTests", {
        "TR4 no span around a file's read": (
            'using var span = Tracing.Source.StartActivity("read file");', "using var span = (Activity?)null;"),
        "TR5 a file refused whole is not an error": (
            "if (entry.Outcome is not (FileOutcome.Processed or FileOutcome.Duplicate))", "if (entry.Outcome is FileOutcome.TooLarge)"),
        "TR6 the span ends before the file's events are saved": (
            "                _store.Save(entry, read);\n", "                span?.Stop();\n                _store.Save(entry, read);\n"),
    }),
    "trace-scheduling": ("src/EdgeAgent/Scheduling/SchedulingConnector.cs", "TracingTests", {
        "TR7 a page's shifts saved outside its span": (
            "                // The page's shifts and the state they move the sync to, in one transaction.\n",
            "                span?.Stop();\n"),
    }),
    "trace-sender": ("src/EdgeAgent/Sending/OutboxSender.cs", "TracingTests", {
        "TR8 no traceparent header": (
            "var traceParent = e.Trace is { } t && spans.TryGetValue(t, out var span) ? span.Id : e.Trace;", "string? traceParent = null;"),
        "TR9 the header names the read, not the send": (
            "var traceParent = e.Trace is { } t && spans.TryGetValue(t, out var span) ? span.Id : e.Trace;", "var traceParent = e.Trace;"),
        "TR10 each send a new trace": (
            'StartActivity("send to Kafka", ActivityKind.Producer, read)', 'StartActivity("send to Kafka", ActivityKind.Producer, default(ActivityContext))'),
        "TR11 a batch Kafka did not acknowledge is not an error": ("if (ok < events)", "if (ok < 0)"),
        "TR12 the last send span left current for the whole batch": ("        Activity.Current = current;\n        return spans;", "        return spans;"),
    }),
    "trace-cloud-header": ("src/CloudService/Tracing.cs", "TraceTests", {
        "TR13 any traceparent version accepted": (" || header[0] != (byte)'0' || header[1] != (byte)'0'", ""),
        "TR14 the header kept as sent, not as parsed": ("        return Format(context);\n    }", "        return Encoding.ASCII.GetString(header);\n    }"),
    }),
    "trace-cloud-consumer": ("src/CloudService/Ingest/EventConsumer.cs", "TraceTests", {
        "TR15 events kept under the agent's span, not the store's": (
            "m with { TraceParent = Tracing.Format(s.Context) } : m", "m : m"),
        "TR16 each store span a new trace": (
            'StartActivity("store events", ActivityKind.Consumer, sent)', 'StartActivity("store events", ActivityKind.Consumer, default(ActivityContext))'),
        "TR17 the alert's span a new trace": (
            'StartActivity("raise alert", ActivityKind.Internal, evidence, startTime: started)',
            'StartActivity("raise alert", ActivityKind.Internal, default(ActivityContext), startTime: started)'),
        "TR18 the last store span left current for the whole batch": (
            "        Activity.Current = current;\n        IReadOnlyList<KafkaMessage> traced", "        IReadOnlyList<KafkaMessage> traced"),
    }),
    "trace-cloud-store": ("src/CloudService/Storage/EventStore.cs", "TraceTests", {
        "TR19 the event's trace not stored": ("m.Topic, m.Partition, m.Offset, m.TraceParent)", "m.Topic, m.Partition, m.Offset, null)"),
    }),
    "trace-cloud-rules": ("src/CloudService/Alerts/AlertRules.cs", "TraceTests", {
        "TR20 a cooler alert under the last warm reading's trace, not the one that raised it": (
            "(array_agg(r.trace ORDER BY r.at))[1]", "(array_agg(r.trace ORDER BY r.at DESC))[1]"),
        "TR21 a missing export under the latest event's trace, not the first late one": (
            "ORDER BY e.occurred_at, e.key LIMIT 1", "ORDER BY e.occurred_at DESC, e.key LIMIT 1"),
        "TR22 the alert returned without its trace": ("severity, detail::text, trace", "severity, detail::text, NULL"),
    }),
    "trace-cloud-schema": ("src/CloudService/Storage/Schema/003_traces.sql", "TraceTests", {
        "TR23 any text stored as an event's trace": (
            "ALTER TABLE events ADD COLUMN trace text CHECK (trace ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$');",
            "ALTER TABLE events ADD COLUMN trace text;"),
        "TR24 any text stored as an alert's trace": (
            "ALTER TABLE alerts ADD COLUMN trace text CHECK (trace ~ '^00-[0-9a-f]{32}-[0-9a-f]{16}-0[01]$');",
            "ALTER TABLE alerts ADD COLUMN trace text;"),
    }),
    "cloud-setup": ("src/CloudService/CloudSetup.cs", "KafkaSettingsTests", {
        "U1 TLS credentials not required": (
            ".Validate(o => o.AllowPlaintext || (o.SaslUsername.Length > 0 && o.SaslPassword.Length > 0),", ".Validate(o => true,"),
    }),
}

root = Path(sys.argv[1])
chosen = sys.argv[2:] or [t for t, (_, tests, _) in TARGETS.items() if tests not in (REAL_RUN, DEMO)]


def project(rel: str) -> str:
    """The .NET project a source file belongs to; its tests are in tests/<project>.Tests."""
    return "CloudService" if rel.startswith("src/CloudService/") else "EdgeAgent"


def build(p: str) -> list[str]:
    return ["dotnet", "build", str(root / f"tests/{p}.Tests"), "-v", "q", "-nologo"]


for p in sorted({project(TARGETS[t][0]) for t in chosen
                 if TARGETS[t][1] not in (REAL_RUN, DEMO) and not TARGETS[t][1].endswith(".py") and not TARGETS[t][1].startswith("npm:")}):
    base = subprocess.run(build(p), capture_output=True, text=True)
    if base.returncode:
        sys.exit(f"the unmutated {p} does not build; fix that first:\n" + base.stdout[-800:])

for target in chosen:
    rel, test_class, mutations = TARGETS[target]
    src = root / rel
    original = src.read_text()
    try:
        for name, pairs in mutations.items():
            mutated = original
            for old, new in (pairs if isinstance(pairs, list) else [pairs]):
                assert original.count(old) == 1, f"{name}: pattern found {original.count(old)} times"
                mutated = mutated.replace(old, new)
            src.write_text(mutated)
            if test_class in (REAL_RUN, DEMO):  # each builds what it runs; a mutation that does not build fails the run
                r = subprocess.run([sys.executable, "-I", str(root / test_class), str(root)], capture_output=True, text=True, timeout=1500)
                failed = re.findall(r"^FAIL  (.+)$", r.stdout, re.M)  # each with its numbers
                verdict = ("CAUGHT by " + "; ".join(failed) if failed else "SURVIVED" if r.returncode == 0
                           else "RUN FAILED (mutation not tested)\n" + (r.stdout + r.stderr)[-600:])
                print(f"{name}: {verdict}")
                continue
            if test_class.startswith("npm:"):
                web = root / "src/dashboard-web"
                steps = [["npx", "eslint", "."], ["npx", "vitest", "run"]] if test_class == "npm:test" else [["npm", "run", "build"]]
                caught, ran = [], True
                for cmd in steps:
                    r = subprocess.run(cmd, cwd=web, capture_output=True, text=True, timeout=300)
                    out = r.stdout + r.stderr
                    if cmd[1] == "vitest" and not re.search(r"Tests\s+\d+", out):
                        ran = False  # it never got to the tests (the mutation broke the module)
                    if r.returncode:
                        failed = sorted(set(re.findall(r"FAIL\s+\S+\s+>\s+(.+?)\s*$", out, re.M)))
                        caught.append(" ".join(cmd[1:2]) + (": " + "; ".join(failed) if failed else ""))
                if not ran and not caught:
                    print(f"{name}: TESTS DID NOT RUN (mutation not tested)")
                else:
                    print(f"{name}: {'CAUGHT by ' + ' | '.join(caught) if caught else 'SURVIVED'}")
                continue
            if test_class.endswith(".py"):
                r = subprocess.run([str(root / ".venv/bin/python"), "-m", "pytest", test_class, "-q", "-p", "no:cacheprovider"],
                                   cwd=root, capture_output=True, text=True, timeout=300)
                failed = sorted(set(re.findall(r"FAILED \S+::(\w+)", r.stdout)))
                print(f"{name}: {'CAUGHT by ' + ', '.join(failed) if failed else 'SURVIVED'}")
                continue
            p, classes = project(rel), test_class.split()
            b = subprocess.run(build(p), capture_output=True, text=True)
            if b.returncode:
                print(f"{name}: BUILD FAILED (mutation not tested)\n{b.stdout[-600:]}")
                continue
            exe = root / f"tests/{p}.Tests/bin/Debug/net10.0/{p}.Tests"
            r = subprocess.run([str(exe), *[a for c in classes for a in ("-class", f"{p}.Tests.{c}")], "-noColor"],
                               capture_output=True, text=True, timeout=180)
            failed = sorted(set(re.findall(rf"((?:{'|'.join(classes)})\.\w+).*? \[FAIL\]", r.stdout)))
            if not failed and not re.search(r"Total: [1-9]\d*, Errors: 0, Failed: 0", r.stdout):
                print(f"{name}: TESTS DID NOT RUN (mutation not tested)\n{r.stdout[-600:]}")
                continue
            print(f"{name}: {'CAUGHT by ' + ', '.join(failed) if failed else 'SURVIVED'}")
    finally:
        src.write_text(original)
