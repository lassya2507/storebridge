"""Break the code on purpose, one bug at a time, and check a test catches each.

Usage (from the repo root):  python3 -I tools/mutate.py "$PWD" [target ...]
Targets: scanner, ledger, connector, csv, sink, options, worker, sensor-parser (default: all).
Each mutation is applied to the original source, the tests for that class are run, and the
original file is always restored, even if the script is interrupted. A pattern that no longer
matches stops the run: update it rather than let a mutation go untested.
"""
import re
import subprocess
import sys
from pathlib import Path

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
            "if (entry.IsFinal)\n            {\n                Index(entry);",
            "if (entry.Path.Length > 0)\n            {\n                Index(entry);"),
        "L5 torn write left in place": ("_stream.SetLength(end);", "_ = end;"),
        "L6 unreadable lines not counted": ("unreadable++;", ""),
        "L7 no lock: two agents share a ledger": ("FileShare.None);", "FileShare.ReadWrite);"),
        "L8 duplicate not final": (
            "Outcome is FileOutcome.Processed or FileOutcome.Duplicate", "Outcome is FileOutcome.Processed"),
        "L9 torn write not counted": ("end < bytes.Length ? 1 : 0", "0"),
    }),
    # A mutation is one (old, new) pair, or a list of pairs applied together.
    "connector": ("src/EdgeAgent/FileDrop/FileDropConnector.cs", "FileDropConnectorTests", {
        "C1 a storage failure is swallowed": (
            "_sink.Store(new FileRead<T>(file.Path, result.Records, quarantined, resolved));",
            "try { _sink.Store(new FileRead<T>(file.Path, result.Records, quarantined, resolved)); } catch (InvalidOperationException) { }"),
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
            'Readiness.Refused => Entry(file, null, FileOutcome.Refused, "a link, or a file the agent may not open; not opened")',
            "Readiness.Refused => null"),
        "C8 cut-off last row silently dropped": (
            "quarantined = [.. result.Quarantined,\n"
            "                CsvFile.Quarantine(_storeId, Path.GetFileName(file.Path), row, tail, UnterminatedReason)];",
            "quarantined = result.Quarantined; _ = (row, tail);"),
        "R1 no check that it is the same file, grown": (
            "var grown = bytes.Length >= earlier.PrefixLength\n"
            "            && Sha256Hex(bytes.AsSpan(0, (int)earlier.PrefixLength)) == earlier.PrefixSha256;",
            "var grown = true;"),
        "R2 > instead of >= on complete rows": ("completeRows >= earlier.Row", "completeRows > earlier.Row"),
        "R3 cut-off point not recorded in the ledger": (
            "with { CutOff = cutOff }", "with { CutOff = cutOff is null ? null : null }"),
        "R4 resolution never passed to the store": (
            "_sink.Store(new FileRead<T>(file.Path, result.Records, quarantined, resolved));",
            "_sink.Store(new FileRead<T>(file.Path, result.Records, quarantined, null));"),
        "R5 prefix compared one byte short": (
            "Sha256Hex(bytes.AsSpan(0, (int)earlier.PrefixLength))",
            "Sha256Hex(bytes.AsSpan(0, (int)earlier.PrefixLength - 1))"),
        "R6 fingerprint taken over the whole file, not the part before the cut": (
            "Sha256Hex(bytes.AsSpan(0, parseLength))", "Sha256Hex(bytes)"),
        "R7 resolves even when the row is still cut off": (
            "return grown && completeRows >= earlier.Row ? earlier.Row : null;",
            "return grown ? earlier.Row : null;"),
    }),
    "csv": ("src/EdgeAgent/Csv/CsvFile.cs", "PosCsvParserTests", {
        "K1 byte-order mark kept in the first column name": ("header[0] = header[0].TrimStart('\\uFEFF');", "_ = header;"),
        "K2 lenient UTF-8": ("new(false, throwOnInvalidBytes: true)", "new(false, throwOnInvalidBytes: false)"),
        "K3 a column may appear twice": ("if (!position.TryAdd(header[i], i))", "if (!position.TryAdd(header[i], i) && i < 0)"),
        "K4 a bad row silently dropped": (
            "quarantined.Add(Quarantine(storeId, sourceFile, row, ToCsv(fields), reason ?? \"row rejected\"));",
            "_ = reason;"),
        "P1 quarantine key ignores the row": (
            "storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)",
            "storeId, sourceFile, content, reason)"),
        "P2 quarantine key ignores the file": (
            "storeId, sourceFile, row.ToString(CultureInfo.InvariantCulture), content, reason)",
            "storeId, row.ToString(CultureInfo.InvariantCulture), content, reason)"),
    }),
    "sink": ("src/EdgeAgent/FileDrop/JsonLinesSink.cs", "JsonLinesSinkTests", {
        "S1 resolution never written": (
            "if (read.ResolvedCutOffRow is { } resolved)", "if (read.ResolvedCutOffRow is { } resolved && resolved < 0)"),
        "S2 quarantine key not written": ("row.Row, row.Reason, row.Key, row.Content", "row.Row, row.Reason, null, row.Content"),
        "S3 a restart overwrites the files": ("FileMode.Append", "FileMode.Create"),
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
        "W1 a failed poll stops the agent": ("catch (Exception e)", "catch (Exception e) when (e is OperationCanceledException)"),
        "W2 the worker never polls": ("                PollAll();\n", ""),
        "W3 one failing connector stops the rest": (
            "connector.Name, e.GetType().Name);\n            }",
            "connector.Name, e.GetType().Name);\n                break;\n            }"),
    }),
    "sensor-parser": ("src/EdgeAgent/Sensors/SensorCsvParser.cs", "SensorCsvParserTests", {
        "X1 another store's reading accepted": ("if (store != storeId) return", "if (store != storeId && store.Length < 0) return"),
        "X2 a time without a zone accepted": (
            "\"yyyy-MM-dd'T'HH:mm:ss'Z'\", ", "\"yyyy-MM-dd'T'HH:mm:ss\", \"yyyy-MM-dd'T'HH:mm:ss'Z'\", "),
        "X3 a conflicting value accepted": ("&& first.Value != value)", "&& first.Value != value && row < 0)"),
        "X4 key ignores the value": (
            "CsvFile.Sha256Hex(moment + CsvFile.LengthPrefixed(CsvFile.Canonical(value)))", "CsvFile.Sha256Hex(moment)"),
        "X5 key and conflict check ignore the time": (
            'CsvFile.LengthPrefixed(storeId, asset, metric, at.ToString("O", CultureInfo.InvariantCulture))',
            "CsvFile.LengthPrefixed(storeId, asset, metric)"),
        "X6 extreme values quarantined": (
            "is not a number\";\n",
            "is not a number\";\n        if (value > 15m || value < -10m) return \"out of range\";\n"),
        "X7 offset not converted to UTC": ("at = at.ToUniversalTime();", "at = at.ToOffset(at.Offset);"),
        "X8 blank asset accepted": ("if (string.IsNullOrWhiteSpace(asset)) return", "if (asset.Length < 0) return"),
    }),
}

root = Path(sys.argv[1])
chosen = sys.argv[2:] or list(TARGETS)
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
