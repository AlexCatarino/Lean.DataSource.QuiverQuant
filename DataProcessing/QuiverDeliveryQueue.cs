/*
 * QUANTCONNECT.COM - Democratizing Finance, Empowering Individuals.
 * Lean Algorithmic Trading Engine v2.0. Copyright 2014 QuantConnect Corporation.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
*/

using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Linq;
using System.Text;
using QuantConnect.Logging;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// Publishes a dataset's rows once each, to its ticker files and its universe, in files live has not read. A ledger
    /// next to them records each row under the ticker Quiver gave it, with the company it was published under, the one
    /// ticker file holding it and its days. So whatever later map files, labels or re-uploads say, a delivered row keeps
    /// its company and is not published again. What a run writes stays open in the ledger until a later run sees it in
    /// the delivered files, as a publication can lose files.
    /// </summary>
    /// <param name="destinationFolder">The folder the run writes</param>
    /// <param name="processedFolder">The folder of the delivered files</param>
    /// <param name="rowDate">The date a row carries of its own: the advice, action, filing or trade</param>
    /// <param name="identity">What identifies a row when Quiver re-uploads it, the whole row by default</param>
    /// <remarks>Rows are a ticker file's line without its first column, the day it becomes available, and a
    /// universe file's line without its first two columns, the security and its ticker.</remarks>
    public class QuiverDeliveryQueue(string destinationFolder, string processedFolder, Func<string, DateTime?> rowDate, Func<string, string> identity = null)
    {
        /// <summary>
        /// The start of the ledger's file names, one per year of the rows' dates so a run rewrites few: no ticker file,
        /// since a ticker has no '_'
        /// </summary>
        public const string LedgerPrefix = "_ledger_";

        /// <summary>
        /// The days before the ledger's last delivery from which a run looks for rows published without their ledger
        /// </summary>
        public const int ReconcileDays = 30;

        private readonly Func<string, string> _identity = identity ?? (x => x);
        private readonly Dictionary<(string Ticker, string Id), Entry> _added = [];
        private readonly Dictionary<string, ILookup<string, DateTime>> _tickerFiles = [];
        private readonly Dictionary<DateTime, HashSet<(string Sid, string Id)>> _universeFiles = [];

        /// <summary>
        /// Queues a fetched row
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="row">The row without the day it becomes available</param>
        /// <param name="mapDate">The date the ticker named the company: the row's own date, never its delivery</param>
        /// <param name="labeled">When Quiver last labeled the row, where it relabels past rows with later tickers</param>
        public void Add(string ticker, string row, DateTime mapDate, DateTime? labeled = null) => Add(new Entry
        {
            Ticker = ticker.ToUpperInvariant(),
            Row = row,
            MapDate = mapDate.Date,
            Labeled = labeled?.Date
        });

        /// <summary>
        /// Queues a row a first build writes itself, for <see cref="WriteLedger"/>
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="row">The row without the day it becomes available</param>
        /// <param name="mapDate">The date the ticker named the company</param>
        /// <param name="labeled">When Quiver last labeled the row</param>
        /// <param name="sid">The company it is published under, null when the ticker does not map</param>
        /// <param name="tickerFile">The ticker whose file holds it, null when none does</param>
        /// <param name="tickerDate">Its day in that file</param>
        /// <param name="universeDate">The universe file holding it, null when none does</param>
        public void AddDelivered(string ticker, string row, DateTime mapDate, DateTime? labeled, string sid, string tickerFile, DateTime tickerDate, DateTime? universeDate) => Add(new Entry
        {
            Ticker = ticker.ToUpperInvariant(),
            Row = row,
            MapDate = mapDate.Date,
            Labeled = labeled?.Date,
            Sid = sid,
            TickerDate = tickerFile == null ? null : tickerDate,
            File = tickerFile,
            TickerOpen = tickerFile == null ? Open.No : Open.OnItsDay,
            UniverseDate = universeDate,
            UniverseOpen = universeDate == null ? Open.No : Open.OnItsDay
        });

        private void Add(Entry row)
        {
            var key = (row.Ticker, _identity(row.Row));
            // A row Quiver lists twice is published once, as its earliest copy
            if (!_added.TryGetValue(key, out var added) || row.MapDate < added.MapDate)
            {
                _added[key] = row;
            }
        }

        /// <summary>
        /// Writes the queued rows no ledger entry has to the output of the day, with what earlier rows still lack, and
        /// the ledger. A row that cannot be published yet stays in the ledger for a later run: on a second run on a day,
        /// without map files, or while its ticker does not map.
        /// </summary>
        /// <param name="tickerDate">The first column of the rows this run adds to ticker files</param>
        /// <param name="universeDate">The universe file this run adds to</param>
        /// <param name="universeRead">Whether live may have read that universe file already</param>
        /// <param name="map">The US Equity map files</param>
        /// <returns>False when a file could not be written</returns>
        public bool Publish(DateTime tickerDate, DateTime universeDate, bool universeRead, QuiverEquityMap map)
        {
            var universeDates = ReadUniverseDates();
            var cutoff = LedgerEnd() is { } end ? new[] { end, tickerDate }.Min().AddDays(-ReconcileDays) : DateTime.MinValue;
            var recent = ReadTickerRows(cutoff);

            // The ledger's entries that may change: the others are only read
            var ids = _added.Keys.Select(x => x.Id).ToHashSet();
            var mapped = universeDates.Count > 0;
            var entries = new List<Entry>();
            foreach (var entry in ReadLedger())
            {
                mapped |= entry.Sid != null || entry.Unmapped;
                if (!entry.Complete || entry.IsOpen || entry.LastDate >= cutoff || ids.Contains(_identity(entry.Row)) || RenamedFile(entry, map) != null)
                {
                    entries.Add(entry);
                }
            }

            entries.ForEach(Confirm);
            Recover(entries, recent, universeDates.Where(x => x >= cutoff), map);
            Merge(entries, map);

            // A store that never had map files publishes its ticker files alone. One that had them waits for them: the
            // file of a row's own ticker can be another company's.
            var outage = !map.Available && (mapped || !map.Missing);
            // Live reads a ticker's rows of a day, and a universe file, once
            var delivered = universeRead || recent.Any(x => x.Date == tickerDate);
            if (outage || delivered)
            {
                Log.Trace($"QuiverDeliveryQueue.Publish(): {(outage ? "No map files" : $"{tickerDate:yyyyMMdd} is delivered")}, {entries.Count(x => !x.Complete)} rows wait for the next run");
            }

            var tickerRows = new Dictionary<string, (List<(DateTime Date, string Id)> Removed, List<string> Added)>();
            (List<(DateTime Date, string Id)> Removed, List<string> Added) Changes(string ticker) =>
                tickerRows.TryGetValue(ticker, out var changes) ? changes : tickerRows[ticker] = ([], []);
            var universeRows = new Dictionary<DateTime, List<string>>();
            void AddUniverseRow(Entry entry, QuiverIssuer issuer)
            {
                var date = entry.UniverseDate.Value;
                if (!universeRows.TryGetValue(date, out var rows))
                {
                    universeRows[date] = rows = [];
                }
                rows.Add($"{entry.Sid},{issuer?.Ticker(date) ?? issuer?.LastTicker ?? entry.Ticker},{entry.Row}");
            }
            foreach (var entry in outage ? [] : entries)
            {
                var id = _identity(entry.Row);
                var issuer = Company(entry, map);
                if (RenamedFile(entry, map) is { } renamed)
                {
                    // Live read the row under the old ticker that day; a backtest with these maps reads the new one's file
                    entry.Leave();
                    (entry.File, entry.TickerOpen) = (renamed, Open.OnItsDay);
                }
                else if (!delivered && entry.Sid == null && entry.TickerDate is { } date && issuer?.Ticker(date) is { } read && entry.File != read)
                {
                    // It went to its own ticker's file before that ticker mapped, and its company's subscription reads another
                    entry.Leave();
                    (entry.File, entry.TickerDate) = (null, null);
                }
                foreach (var (ticker, day) in entry.Left)
                {
                    Changes(ticker).Removed.Add((day, id));
                }
                if (entry.TickerOpen == Open.OnItsDay && !TickerFile(entry.File)[id].Contains(entry.TickerDate.Value))
                {
                    Changes(entry.File).Added.Add($"{entry.TickerDate:yyyyMMdd},{entry.Row}");
                }
                if (entry.UniverseOpen == Open.OnItsDay)
                {
                    AddUniverseRow(entry, issuer);
                }
                if (!delivered && entry.TickerDate == null && map.FileTicker(entry.Ticker, issuer, tickerDate) is { } file)
                {
                    Changes(file).Added.Add($"{tickerDate:yyyyMMdd},{entry.Row}");
                    (entry.File, entry.TickerDate, entry.TickerOpen) = (file, tickerDate, Open.Yes);
                }
                if (!delivered && entry.UniverseDate == null && issuer != null)
                {
                    entry.Sid ??= issuer.Sid;
                    (entry.UniverseDate, entry.UniverseOpen) = (universeDate, Open.Yes);
                    AddUniverseRow(entry, issuer);
                }
                entry.Unmapped = map.Available && entry.Sid == null;
            }

            try
            {
                Directory.CreateDirectory(destinationFolder);
                foreach (var (ticker, (removed, added)) in tickerRows)
                {
                    var name = $"{ticker.ToLowerInvariant()}.csv";
                    var lines = ReadLines(Path.Combine(processedFolder, name));
                    foreach (var (date, id) in removed)
                    {
                        // One copy: two companies can have the same content
                        var index = lines.FindIndex(x => x.StartsWith($"{date:yyyyMMdd},", StringComparison.Ordinal) && _identity(x[9..]) == id);
                        if (index >= 0)
                        {
                            lines.RemoveAt(index);
                        }
                    }
                    File.WriteAllLines(Path.Combine(destinationFolder, name), lines.Concat(added).OrderBy(x => x.Split(',')[0], StringComparer.Ordinal));
                }
                foreach (var (date, rows) in universeRows)
                {
                    var name = $"{date:yyyyMMdd}.csv";
                    // A file dated after the run's day may be delivered already; live has not read it yet
                    var lines = ReadLines(Path.Combine(processedFolder, "universe", name)).Concat(rows).Distinct().OrderBy(x => x, StringComparer.Ordinal);
                    File.WriteAllLines(Path.Combine(Directory.CreateDirectory(Path.Combine(destinationFolder, "universe")).FullName, name), lines);
                }
                WriteLedger(entries);
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverDeliveryQueue.Publish(): Failed to write the dataset's files");
                return false;
            }
            return true;
        }

        /// <summary>
        /// Writes the ledger of a first build
        /// </summary>
        public void WriteLedger() => WriteLedger(_added.Values);

        /// <summary>
        /// The company of a row: the one it was published under, whatever its ticker maps to since, else the one its
        /// ticker named
        /// </summary>
        private static QuiverIssuer Company(Entry entry, QuiverEquityMap map) =>
            map.Issuer(entry.Sid) ?? map.Find(entry.Ticker, entry.MapDate, entry.Labeled);

        /// <summary>
        /// The file a subscription to a delivered row's company reads on the row's day when map files published since
        /// renamed the company by then, null when that file holds the row
        /// </summary>
        private static string RenamedFile(Entry entry, QuiverEquityMap map)
        {
            if (entry.TickerDate is not { } date || map.Issuer(entry.Sid) is not { } issuer
                || issuer.Ticker(date) is not { } ticker || entry.File == ticker)
            {
                return null;
            }
            var named = map.Find(entry.Ticker, entry.MapDate, entry.Labeled);
            if (named?.Sid == entry.Sid)
            {
                return ticker;
            }
            // Maps can also move the security identifier to another company. One that left the ticker long before the
            // row, by maps that did not know it then, is the same company if no other is meant. A recovered entry's
            // ticker is its file's, so who reads the file on its day counts.
            var other = entry.Recovered ? map.User(entry.File, date) : named;
            return other == null && issuer.Used(entry.Ticker) ? ticker : null;
        }

        /// <summary>
        /// Closes what the delivered files hold of an entry's open outputs, and forgets what they lack. A row that was
        /// delivered before, or is history, is written again on its own day instead.
        /// </summary>
        private void Confirm(Entry entry)
        {
            var id = _identity(entry.Row);
            entry.Left.RemoveAll(x => !TickerFile(x.Ticker)[id].Contains(x.Date));
            if (entry.TickerOpen != Open.No && TickerFile(entry.File)[id].Contains(entry.TickerDate.Value))
            {
                entry.TickerOpen = Open.No;
            }
            if (entry.UniverseOpen != Open.No && UniverseFile(entry.UniverseDate.Value).Contains((entry.Sid, id)))
            {
                entry.UniverseOpen = Open.No;
            }
            if (entry.TickerOpen == Open.Yes)
            {
                (entry.File, entry.TickerDate, entry.TickerOpen) = (null, null, Open.No);
            }
            if (entry.UniverseOpen == Open.Yes)
            {
                (entry.UniverseDate, entry.UniverseOpen) = (null, Open.No);
            }
        }

        /// <summary>
        /// Records the recent delivered rows the ledger lacks, as when a run published them without it. Quiver's ticker
        /// is unknown for a row no entry has: the company whose subscription reads its file on its day is the row's.
        /// </summary>
        private void Recover(List<Entry> entries, List<(string Ticker, DateTime Date, string Row)> tickerRows, IEnumerable<DateTime> universeDates, QuiverEquityMap map)
        {
            var byId = entries.GroupBy(x => _identity(x.Row)).ToDictionary(x => x.Key, x => x.ToList());
            List<Entry> Same(string row)
            {
                var id = _identity(row);
                return byId.TryGetValue(id, out var same) ? same : byId[id] = [];
            }
            Entry Recovered(string ticker, DateTime date, string row)
            {
                var entry = new Entry { Ticker = ticker, Row = row, MapDate = rowDate(row) ?? date, Labeled = date, Recovered = true };
                entries.Add(entry);
                Same(row).Add(entry);
                return entry;
            }

            foreach (var (ticker, date, row) in tickerRows)
            {
                var same = Same(row);
                if (same.Any(x => (x.File == ticker && x.TickerDate == date) || x.Left.Contains((ticker, date))))
                {
                    continue;
                }
                var reader = map.User(ticker, date);
                // The other copy of a row whose move to its company's file was published in part
                var moved = same.FirstOrDefault(x => x.TickerDate == date && Company(x, map) is { } company
                    && (reader == null || reader.Sid == company.Sid) && company.Used(ticker) && company.Used(x.File));
                // A row moved, as its ticker mapped, to the file of a company whose subscription did not read the first
                moved ??= same.FirstOrDefault(x => x.Sid == null && x.TickerDate < date && reader != null && Company(x, map)?.Sid == reader.Sid);
                if (moved != null)
                {
                    if (reader == null)
                    {
                        moved.Left.Add((ticker, date));
                    }
                    else
                    {
                        moved.Leave();
                        (moved.File, moved.TickerDate) = (ticker, date);
                    }
                    continue;
                }
                var entry = same.FirstOrDefault(x => x.TickerDate == null && (x.Ticker == ticker || Company(x, map)?.Ticker(date) == ticker));
                if (entry == null)
                {
                    // Already delivered to the company, on another day
                    if (reader != null && same.Any(x => x.TickerDate != null && Company(x, map)?.Sid == reader.Sid))
                    {
                        continue;
                    }
                    entry = Recovered(ticker, date, row);
                    // A company listed after the row's own date only took the ticker of its file
                    entry.Sid = reader?.MapFile.FirstDate <= entry.MapDate ? reader.Sid : null;
                }
                (entry.File, entry.TickerDate) = (ticker, date);
            }
            foreach (var date in universeDates)
            {
                foreach (var line in ReadLines(UniversePath(date)).Select(x => x.Split(',', 3)).Where(x => x.Length == 3))
                {
                    var (sid, ticker, row) = (line[0], line[1].ToUpperInvariant(), line[2]);
                    var same = Same(row);
                    if (same.Any(x => x.Sid == sid && x.UniverseDate != null))
                    {
                        continue;
                    }
                    var open = same.Where(x => x.UniverseDate == null).ToList();
                    var entry = open.FirstOrDefault(x => Company(x, map)?.Sid == sid || x.Sid == sid);
                    // Maps published since can give the row's company another identifier, and this one to another company
                    if (entry == null && map.User(ticker, date)?.Sid != sid)
                    {
                        entry = open.FirstOrDefault(x => x.Ticker == ticker || x.File == ticker);
                    }
                    entry ??= Recovered(ticker, date, row);
                    entry.Sid = sid;
                    entry.UniverseDate = date;
                }
            }
        }

        /// <summary>
        /// Adds the queued rows no entry has. A queued row gives a recovered entry Quiver's ticker, and an undecided one
        /// its latest label.
        /// </summary>
        private void Merge(List<Entry> entries, QuiverEquityMap map)
        {
            var known = entries.Where(x => !x.Recovered).ToDictionary(x => (x.Ticker, _identity(x.Row)));
            var byId = entries.GroupBy(x => _identity(x.Row)).ToDictionary(x => x.Key, x => x.ToList());
            foreach (var (key, added) in _added)
            {
                if (!known.TryGetValue(key, out var entry))
                {
                    var same = byId.TryGetValue(key.Id, out var entriesOfId) ? entriesOfId : byId[key.Id] = [];
                    var sid = same.Count == 0 ? null : Company(added, map)?.Sid;
                    // Quiver can send a row again under another ticker of its company
                    entry = same.FirstOrDefault(x => sid != null && (x.Sid ?? Company(x, map)?.Sid) == sid)
                        ?? same.FirstOrDefault(x => x.Recovered && (x.Ticker == key.Ticker || x.File == key.Ticker));
                    if (entry == null)
                    {
                        entries.Add(added);
                        same.Add(added);
                        continue;
                    }
                    if (!entry.Recovered)
                    {
                        continue;
                    }
                    (entry.Ticker, entry.Recovered) = (key.Ticker, false);
                    (entry.MapDate, entry.Labeled) = (added.MapDate, added.Labeled);
                }
                else if (entry.Sid == null)
                {
                    (entry.MapDate, entry.Labeled) = (added.MapDate, added.Labeled);
                }
            }
        }

        /// <summary>
        /// The last day a ledger entry was delivered, null without any
        /// </summary>
        private DateTime? LedgerEnd()
        {
            var end = ReadLedger().Select(x => x.LastDate).DefaultIfEmpty().Max();
            return end == default ? null : end;
        }

        private IEnumerable<Entry> ReadLedger() => Directory.Exists(processedFolder)
            ? Directory.EnumerateFiles(processedFolder, $"{LedgerPrefix}*.csv").Order(StringComparer.Ordinal)
                .SelectMany(path => File.ReadLines(path).Select(line => Entry.Parse(line, Path.GetFileName(path)))).Where(x => x != null)
            : [];

        /// <summary>
        /// Writes the ledger files of the entries that changed, with the delivered files' other entries
        /// </summary>
        private void WriteLedger(IEnumerable<Entry> entries)
        {
            foreach (var file in entries.Where(x => x.ToString() != x.Line).GroupBy(x => x.LedgerFile))
            {
                var changed = file.Where(x => x.Line != null).ToDictionary(x => x.Line, x => x.ToString());
                var path = Path.Combine(processedFolder, file.Key);
                var lines = ReadLines(path).Select(x => changed.GetValueOrDefault(x, x))
                    .Concat(file.Where(x => x.Line == null).Select(x => x.ToString()).Order(StringComparer.Ordinal));
                File.WriteAllLines(Path.Combine(Directory.CreateDirectory(destinationFolder).FullName, file.Key), lines);
            }
        }

        /// <summary>
        /// The delivered days of a ticker file's rows, by the rows' identity
        /// </summary>
        private ILookup<string, DateTime> TickerFile(string ticker)
        {
            if (!_tickerFiles.TryGetValue(ticker, out var rows))
            {
                _tickerFiles[ticker] = rows = ReadLines(Path.Combine(processedFolder, $"{ticker.ToLowerInvariant()}.csv"))
                    .Select(x => x.Split(',', 2))
                    .Where(x => x.Length == 2 && TryParseDate(x[0], out _))
                    .ToLookup(x => _identity(x[1]), x => ParseDate(x[0]).Value);
            }
            return rows;
        }

        /// <summary>
        /// The security and identity of each row of a delivered universe file
        /// </summary>
        private HashSet<(string Sid, string Id)> UniverseFile(DateTime date)
        {
            if (!_universeFiles.TryGetValue(date, out var rows))
            {
                _universeFiles[date] = rows = [.. ReadLines(UniversePath(date)).Select(x => x.Split(',', 3)).Where(x => x.Length == 3).Select(x => (x[0], _identity(x[2])))];
            }
            return rows;
        }

        private string UniversePath(DateTime date) => Path.Combine(processedFolder, "universe", $"{date:yyyyMMdd}.csv");

        private List<DateTime> ReadUniverseDates()
        {
            var folder = Path.Combine(processedFolder, "universe");
            return Directory.Exists(folder)
                ? [.. Directory.EnumerateFiles(folder, "*.csv").Select(x => ParseDate(Path.GetFileNameWithoutExtension(x))).OfType<DateTime>().Order()]
                : [];
        }

        /// <summary>
        /// The delivered ticker rows dated from a day
        /// </summary>
        private List<(string Ticker, DateTime Date, string Row)> ReadTickerRows(DateTime start)
        {
            if (!Directory.Exists(processedFolder))
            {
                return [];
            }
            return [.. from path in Directory.EnumerateFiles(processedFolder, "*.csv")
                       let ticker = Path.GetFileNameWithoutExtension(path).ToUpperInvariant()
                       where !ticker.StartsWith('_')
                       from line in ReadTail(path, start)
                       let parts = line.Split(',', 2)
                       where parts.Length == 2 && ParseDate(parts[0]) >= start
                       select (ticker, ParseDate(parts[0]).Value, parts[1])];
        }

        /// <summary>
        /// The last lines of a file, back past the first one dated before a day: rows are in date order
        /// </summary>
        private static List<string> ReadTail(string path, DateTime from)
        {
            const int chunk = 1 << 16;
            using (var stream = File.OpenRead(path))
            {
                if (stream.Length > chunk)
                {
                    stream.Seek(-chunk, SeekOrigin.End);
                    var buffer = new byte[chunk];
                    stream.ReadExactly(buffer);
                    // The chunk may start inside a line
                    List<string> lines = [.. Encoding.UTF8.GetString(buffer).Split('\n').Skip(1).Select(x => x.TrimEnd('\r')).Where(x => x.Length > 0)];
                    if (lines.Count > 0 && TryParseDate(lines[0].Split(',')[0], out var first) && first < from)
                    {
                        return lines;
                    }
                }
            }
            return ReadLines(path);
        }

        /// <summary>
        /// A yyyyMMdd date, null when the text is none
        /// </summary>
        public static DateTime? ParseDate(string value) => TryParseDate(value, out var date) ? date : null;

        private static bool TryParseDate(string value, out DateTime date) =>
            DateTime.TryParseExact(value, "yyyyMMdd", CultureInfo.InvariantCulture, DateTimeStyles.None, out date);

        private static List<string> ReadLines(string path) =>
            File.Exists(path) ? [.. File.ReadLines(path).Where(x => !string.IsNullOrWhiteSpace(x))] : [];

        /// <summary>
        /// Whether an output was written by the last run and is not yet seen in the delivered files
        /// </summary>
        private enum Open
        {
            /// <summary>
            /// It is delivered, or there is none
            /// </summary>
            No,

            /// <summary>
            /// Live has not had it: missing, it is published again on a later day
            /// </summary>
            Yes,

            /// <summary>
            /// Live had it before, or it is history: missing, it is written again on its own day
            /// </summary>
            OnItsDay
        }

        /// <summary>
        /// A row of the ledger
        /// </summary>
        private sealed class Entry
        {
            private string _file;

            /// <summary>
            /// The ticker Quiver gave the row, or when <see cref="Recovered"/> the one of its delivered file
            /// </summary>
            public string Ticker { get; set; }

            public string Row { get; init; }

            public DateTime MapDate { get; set; }

            public DateTime? Labeled { get; set; }

            /// <summary>
            /// Whether it was read from a delivered file, which does not say the ticker Quiver gave it
            /// </summary>
            public bool Recovered { get; set; }

            /// <summary>
            /// The security it was published under, null before its universe row
            /// </summary>
            public string Sid { get; set; }

            /// <summary>
            /// Whether map files named no company for it, so the store has had some
            /// </summary>
            public bool Unmapped { get; set; }

            /// <summary>
            /// The ticker whose file holds it, null when none does
            /// </summary>
            public string File { get; set; }

            /// <summary>
            /// Its day in that file, null when none holds it
            /// </summary>
            public DateTime? TickerDate { get; set; }

            public Open TickerOpen { get; set; }

            /// <summary>
            /// The files it moved from, until the delivered ones lack it
            /// </summary>
            public List<(string Ticker, DateTime Date)> Left { get; private init; } = [];

            /// <summary>
            /// The universe file holding it, null when none does
            /// </summary>
            public DateTime? UniverseDate { get; set; }

            public Open UniverseOpen { get; set; }

            public bool IsOpen => TickerOpen != Open.No || UniverseOpen != Open.No || Left.Count > 0;

            /// <summary>
            /// Whether both outputs hold it. A delisted company has no ticker file, until a map lists it again.
            /// </summary>
            public bool Complete => TickerDate != null && UniverseDate != null;

            public DateTime LastDate => new[] { TickerDate ?? default, UniverseDate ?? default }.Max();

            /// <summary>
            /// The ledger file of the entry, kept when a later label changes its date
            /// </summary>
            public string LedgerFile => _file ?? $"{LedgerPrefix}{MapDate:yyyy}.csv";

            /// <summary>
            /// The line it was read from, null for a new entry
            /// </summary>
            public string Line { get; private init; }

            /// <summary>
            /// Records that its file must lose it
            /// </summary>
            public void Leave() => Left.Add((File, TickerDate.Value));

            public static Entry Parse(string line, string file)
            {
                var parts = line.Split(',', 9);
                if (parts.Length < 9 || ParseDate(parts[1]) is not { } mapDate)
                {
                    return null;
                }
                var files = parts[6].Replace('|', ',').Split(';');
                return new Entry
                {
                    _file = file,
                    Line = line,
                    Ticker = parts[0].Replace('|', ','),
                    MapDate = mapDate,
                    Labeled = ParseDate(parts[2]),
                    Recovered = parts[3].Contains('R'),
                    Unmapped = parts[3].Contains('N'),
                    TickerOpen = parts[3].Contains('T') ? Open.Yes : parts[3].Contains('t') ? Open.OnItsDay : Open.No,
                    UniverseOpen = parts[3].Contains('U') ? Open.Yes : parts[3].Contains('u') ? Open.OnItsDay : Open.No,
                    Sid = parts[4].Length > 0 ? parts[4] : null,
                    TickerDate = ParseDate(parts[5]),
                    File = files[0].Length > 0 ? files[0] : null,
                    Left = [.. files.Skip(1).Select(x => (x[..^9], ParseDate(x[^8..]).Value))],
                    UniverseDate = ParseDate(parts[7]),
                    Row = parts[8]
                };
            }

            public override string ToString()
            {
                var flags = $"{(Recovered ? "R" : "")}{(Unmapped ? "N" : "")}{TickerOpen switch { Open.Yes => "T", Open.OnItsDay => "t", _ => "" }}{UniverseOpen switch { Open.Yes => "U", Open.OnItsDay => "u", _ => "" }}";
                var files = string.Concat(Left.Select(x => $";{x.Ticker}:{x.Date:yyyyMMdd}").Prepend(File));
                // Quiver's ticker can be free text with commas
                return $"{Ticker.Replace(',', '|')},{MapDate:yyyyMMdd},{Labeled:yyyyMMdd},{flags},{Sid},{TickerDate:yyyyMMdd},{files.Replace(',', '|')},{UniverseDate:yyyyMMdd},{Row}";
            }
        }
    }
}
