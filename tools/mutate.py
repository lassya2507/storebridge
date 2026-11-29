"""Break the code on purpose, one bug at a time, and check a test catches each.

Usage (from the repo root):  python3 -I tools/mutate.py "$PWD" [target ...]
Targets: scanner, ledger, connector, csv, outbox, sender, kafka-setup, options, worker, sensor-parser,
timestamps, shift-mapper, tokens, scheduling, scheduling-setup, scheduling-api (default: all of these);
real-run-sender, real-run-publisher (through tools/run_agent.py, about 3 minutes a bug: only when named).
Each mutation is applied to the original source, the tests for that class are run, and the
original file is always restored, even if the script is interrupted. A pattern that no longer
matches stops the run: update it rather than let a mutation go untested.
"""
import re
import subprocess
import sys
from pathlib import Path

REAL_RUN = "tools/run_agent.py"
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
    }),
    "sender": ("src/EdgeAgent/Sending/OutboxSender.cs", "OutboxSenderTests", {
        "S1 marked sent without Kafka's acknowledgement": (
            "if (outcome.IsCompleted && outcome.Result is null)", "if (!outcome.IsCompleted || outcome.Result is null)"),
        "S2 a send Kafka did not acknowledge dead-lettered": (
            "failed++; // not acknowledged", 'dead.Add(new DeadLetter(e, "refused", 0)); failed++; // not acknowledged'),
        "S3 an event too big for one message sent anyway": (
            "if (message.Length + _keyBytes > MaxMessageBytes)", "if (message.Length < 0)"),
        "S4 no new publisher after a fatal error": ("        if (fatal)\n", "        if (fatal && failed < 0)\n"),
        "S5 messages keyed by the event, not the store": (
            "_publisher.PublishAsync(_storeId, message)", "_publisher.PublishAsync(e.Key, message)"),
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
    "real-run-publisher": ("src/EdgeAgent/Sending/KafkaSetup.cs", REAL_RUN, {
        "R4 the producer flushed before it closes": (
            "public void Dispose() => _producer.Dispose();",
            "public void Dispose()\n    {\n        _producer.Flush(TimeSpan.FromSeconds(30));\n        _producer.Dispose();\n    }"),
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
}

root = Path(sys.argv[1])
chosen = sys.argv[2:] or [t for t, (_, tests, _) in TARGETS.items() if tests != REAL_RUN]
build = ["dotnet", "build", str(root / "tests/EdgeAgent.Tests"), "-v", "q", "-nologo"]
exe = root / "tests/EdgeAgent.Tests/bin/Debug/net10.0/EdgeAgent.Tests"

base = subprocess.run(build, capture_output=True, text=True)
if base.returncode:
    sys.exit("the unmutated code does not build; fix that first:\n" + base.stdout[-800:])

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
            if test_class == REAL_RUN:  # it builds the agent itself; a mutation that does not build fails the run
                r = subprocess.run([sys.executable, "-I", str(root / REAL_RUN), str(root)], capture_output=True, text=True, timeout=900)
                failed = re.findall(r"^FAIL  (.+)$", r.stdout, re.M)  # each with its numbers
                verdict = ("CAUGHT by " + "; ".join(failed) if failed else "SURVIVED" if r.returncode == 0
                           else "RUN FAILED (mutation not tested)\n" + (r.stdout + r.stderr)[-600:])
                print(f"{name}: {verdict}")
                continue
            if test_class.endswith(".py"):
                r = subprocess.run([str(root / ".venv/bin/python"), "-m", "pytest", test_class, "-q", "-p", "no:cacheprovider"],
                                   cwd=root, capture_output=True, text=True, timeout=300)
                failed = sorted(set(re.findall(r"FAILED \S+::(\w+)", r.stdout)))
                print(f"{name}: {'CAUGHT by ' + ', '.join(failed) if failed else 'SURVIVED'}")
                continue
            b = subprocess.run(build, capture_output=True, text=True)
            if b.returncode:
                print(f"{name}: BUILD FAILED (mutation not tested)\n{b.stdout[-600:]}")
                continue
            r = subprocess.run([str(exe), "-class", f"EdgeAgent.Tests.{test_class}", "-noColor"],
                               capture_output=True, text=True, timeout=120)
            failed = sorted(set(re.findall(rf"{test_class}\.(\w+).*? \[FAIL\]", r.stdout)))
            print(f"{name}: {'CAUGHT by ' + ', '.join(failed) if failed else 'SURVIVED'}")
    finally:
        src.write_text(original)
