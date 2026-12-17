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
    /// <param name="isOldLayout">Whether a row has an older layout than the dataset's, by default one without a date</param>
    /// <remarks>Rows are a ticker file's line without its first column, the day it becomes available, and a
    /// universe file's line without its first two columns, the security and its ticker.</remarks>
    public class QuiverDeliveryQueue(string destinationFolder, string processedFolder, Func<string, DateTime?> rowDate, Func<string, string> identity = null,
        Func<string, bool> isOldLayout = null)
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
        private readonly Func<string, bool> _isOldLayout = isOldLayout ?? (x => rowDate(x) == null);
        private readonly Dictionary<(string Ticker, string Id), Entry> _added = [];
        private readonly HashSet<(string File, string Line)> _dropped = [];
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
            Ticker = Normalize(ticker),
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
        /// <param name="aliases">The other tickers Quiver lists the row under</param>
        public void AddDelivered(string ticker, string row, DateTime mapDate, DateTime? labeled, string sid, string tickerFile, DateTime tickerDate, DateTime? universeDate, IEnumerable<string> aliases = null) => Add(new Entry
        {
            Ticker = Normalize(ticker),
            Aliases = [.. (aliases ?? []).Select(Normalize)],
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

        // Free text: ';' separates tickers in the ledger
        private static string Normalize(string ticker) => ticker.ToUpperInvariant().Replace(';', ',');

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
        /// <returns>False when a file could not be written, or the delivered ones have rows of an older layout</returns>
        public bool Publish(DateTime tickerDate, DateTime universeDate, bool universeRead, QuiverEquityMap map)
        {
            var universeDates = ReadUniverseDates();
            var ids = _added.Keys.Select(x => x.Id).ToHashSet();
            var mapped = universeDates.Count > 0;
            var last = DateTime.MinValue;
            foreach (var entry in ReadLedger())
            {
                mapped |= entry.Sid != null || entry.Unmapped;
                last = entry.LastDate > last ? entry.LastDate : last;
                if (!entry.Complete || entry.IsOpen || MovedFile(entry, map) != null || Exposed(entry, map))
                {
                    ids.Add(_identity(entry.Row));
                }
            }
            // A store that never had map files publishes its ticker files alone. One that had them waits for them: the
            // file of a row's own ticker can be another company's, and only they tell a delivered row under another ticker.
            if (!map.Available && (mapped || !map.Missing))
            {
                Log.Trace($"QuiverDeliveryQueue.Publish(): No map files, {_added.Count} fetched rows wait for the next run");
                return Hold(ids);
            }

            var cutoff = last == default ? DateTime.MinValue : new[] { last, tickerDate }.Min().AddDays(-ReconcileDays);
            var recent = ReadTickerRows(cutoff);
            // Rows written before they carried their own date look alike: a company's equal filings are not copies
            var recentUniverses = universeDates.Where(x => x >= cutoff).ToList();
            var old = recent.Select(x => (File: x.Ticker, x.Row))
                .Concat(from date in recentUniverses from line in ReadLines(UniversePath(date)) let parts = line.Split(',', 3) where parts.Length == 3 select (File: $"universe {date:yyyyMMdd}", Row: parts[2]))
                .FirstOrDefault(x => _isOldLayout(x.Row));
            if (old.Row != null)
            {
                Log.Error($"QuiverDeliveryQueue.Publish(): {old.File} has a row of an older layout, '{old.Row}': reprocess the dataset's history first");
                return false;
            }
            ids.UnionWith(recent.Select(x => _identity(x.Row)));
            ids.UnionWith(recentUniverses.SelectMany(UniverseFile).Select(x => x.Id));
            // The ledger's entries of the rows that may change: the others are only read
            var entries = ReadLedger().Where(x => x.LastDate >= cutoff || ids.Contains(_identity(x.Row))).ToList();
            Confirm(entries);
            Recover(entries, recent, recentUniverses, map);
            Merge(entries, map, tickerDate);
            Join(entries, map);

            // Live reads a ticker's rows of a day, and a universe file, once
            var delivered = universeRead || recent.Any(x => x.Date == tickerDate);
            if (delivered)
            {
                Log.Trace($"QuiverDeliveryQueue.Publish(): {tickerDate:yyyyMMdd} is delivered, {entries.Count(x => !x.Complete)} rows wait for the next run");
            }

            var left = new List<(string File, DateTime Date, string Id)>();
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
            foreach (var entry in entries)
            {
                var id = _identity(entry.Row);
                if (Exposed(entry, map))
                {
                    entry.Leave();
                    (entry.File, entry.TickerDate, entry.TickerOpen) = (null, null, Open.No);
                }
                // A subscription reads a rename's last day in the old file too: that copy stays the only one until it can go
                else if (MovedFile(entry, map) is { } moved && (entry.Recorded || Company(entry, map)?.Ticker(entry.TickerDate.Value.AddDays(-1)) != entry.File))
                {
                    entry.Leave();
                    (entry.File, entry.TickerOpen) = (moved, Open.OnItsDay);
                    // The file it moves to can hold a copy of that day already
                    entry.Left.RemoveAll(x => x == (entry.File, entry.TickerDate.Value));
                }
                // A copy stays until the one that replaces it is delivered
                left.AddRange(entry.Left.Where(x => entry.Recorded || entry.TickerDate == null || entry.TickerOpen == Open.No || x.Ticker == entry.File).Select(x => (x.Ticker, x.Date, id)));
                if (entry.UniverseOpen == Open.OnItsDay)
                {
                    AddUniverseRow(entry, Company(entry, map));
                }
                // Maps can have changed since the output it has
                var issuer = Current(entry, map);
                if (!delivered && entry.TickerDate == null && map.FileTicker(entry.Ticker, issuer, tickerDate) is { } file)
                {
                    (entry.File, entry.TickerDate, entry.TickerOpen) = (file, tickerDate, Open.Yes);
                }
                if (!delivered && entry.UniverseDate == null && issuer != null)
                {
                    entry.Sid = issuer.Sid;
                    (entry.UniverseDate, entry.UniverseOpen) = (universeDate, Open.Yes);
                    AddUniverseRow(entry, issuer);
                }
                entry.Unmapped = map.Available && entry.Sid == null;
            }

            try
            {
                Directory.CreateDirectory(destinationFolder);
                WriteTickerFiles(entries, left);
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
        /// Whether a row of no known company is in a file that maps published since give to one listed after the row's date
        /// </summary>
        private static bool Exposed(Entry entry, QuiverEquityMap map) =>
            entry is { Sid: null, TickerDate: { } date } && Company(entry, map) == null && map.Readers(entry.File, date).Any(x => x.MapFile.FirstDate > entry.MapDate);

        /// <summary>
        /// An entry's company by the current maps. They can correct its security identifier, and give the old one to
        /// another company: then it is the one its ticker names.
        /// </summary>
        private static QuiverIssuer Current(Entry entry, QuiverEquityMap map)
        {
            var issuer = map.Issuer(entry.Sid);
            var named = map.Find(entry.Ticker, entry.MapDate, entry.Labeled);
            if (issuer == null || named == null || issuer.Sid == named.Sid)
            {
                return issuer ?? named;
            }
            // The one that reads its file, or had the ticker on the row's date when the other did not
            var corrected = (entry is { File: not null, TickerDate: { } date } && map.User(entry.File, date)?.Sid == named.Sid)
                || IsSame(entry, issuer, named)
                || (!entry.Recovered && issuer.Ticker(entry.MapDate) != entry.Ticker && map.User(entry.Ticker, entry.MapDate)?.Sid == named.Sid);
            return corrected ? named : issuer;
        }

        private static string CurrentSid(Entry entry, QuiverEquityMap map) => Current(entry, map)?.Sid ?? entry.Sid;

        /// <summary>
        /// Whether two issuers are one company to a delivered row: maps can list it under two identifiers, with one ticker
        /// </summary>
        private static bool IsSame(Entry entry, QuiverIssuer issuer, QuiverIssuer other) => issuer.Sid == other.Sid
            || ((entry.TickerDate ?? entry.UniverseDate) is { } date && issuer.Ticker(date) is { } ticker && ticker == other.Ticker(date));

        /// <summary>
        /// The company a recovered entry's file or universe row named on its day, null when the maps do not tell
        /// </summary>
        private static QuiverIssuer Owner(Entry entry, QuiverEquityMap map)
        {
            var ticker = entry.File ?? entry.Ticker;
            return map.User(ticker, entry.TickerDate ?? entry.UniverseDate.Value) ?? (map.Issuer(entry.Sid) is { } issuer && issuer.Used(ticker) ? issuer : null);
        }

        /// <summary>
        /// The file a subscription to a delivered row's company reads on the row's day, when map files published since
        /// name the company or renamed it by then, null when that file holds the row. It keeps its day: live read it
        /// then, and a backtest with these maps reads the other file.
        /// </summary>
        private static string MovedFile(Entry entry, QuiverEquityMap map)
        {
            if (entry.TickerDate is not { } date || (entry.Sid == null ? Company(entry, map) : map.Issuer(entry.Sid)) is not { } issuer
                || issuer.Ticker(map.IsHandoff(issuer, date) ? date.AddDays(-1) : date) is not { } ticker || entry.File == ticker)
            {
                return null;
            }
            if (entry.Sid == null)
            {
                return ticker;
            }
            var named = map.Find(entry.Ticker, entry.MapDate, entry.Labeled);
            if (named != null && IsSame(entry, issuer, named))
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
        /// Writes the ticker files that lack a row of an open entry, or still hold one that left. Two companies can have
        /// the same content, one leaving the file the other moves to: a file holds one copy for each entry in it.
        /// </summary>
        private void WriteTickerFiles(List<Entry> entries, List<(string File, DateTime Date, string Id)> left)
        {
            var held = entries.Where(x => x.TickerDate != null).ToLookup(Key);
            var leaving = left.ToLookup(x => x);
            foreach (var file in held.Where(x => x.Any(y => y.TickerOpen != Open.No)).Select(x => x.Key).Union(left).GroupBy(x => x.File))
            {
                var name = $"{file.Key.ToLowerInvariant()}.csv";
                var lines = ReadLines(Path.Combine(processedFolder, name));
                var changed = false;
                foreach (var key in file)
                {
                    var excess = Copies(key) - held[key].Count();
                    foreach (var entry in held[key].Take(-excess))
                    {
                        lines.Add($"{key.Date:yyyyMMdd},{entry.Row}");
                        changed = true;
                    }
                    for (var i = Math.Min(excess, leaving[key].Count()); i > 0; i--)
                    {
                        lines.RemoveAt(lines.FindIndex(x => x.StartsWith($"{key.Date:yyyyMMdd},", StringComparison.Ordinal) && _identity(x[9..]) == key.Id));
                        changed = true;
                    }
                }
                if (changed)
                {
                    File.WriteAllLines(Path.Combine(destinationFolder, name), lines.OrderBy(x => x.Split(',')[0], StringComparer.Ordinal));
                }
            }
        }

        private (string File, DateTime Date, string Id) Key(Entry entry) => (entry.File, entry.TickerDate.Value, _identity(entry.Row));

        /// <summary>
        /// The times a delivered ticker file holds a row on a day
        /// </summary>
        private int Copies((string File, DateTime Date, string Id) key) => TickerFile(key.File)[key.Id].Count(x => x == key.Date);

        /// <summary>
        /// Closes what the delivered files hold of the entries' open outputs, and forgets what they lack. A row that was
        /// delivered before, or is history, is written again on its own day instead.
        /// </summary>
        private void Confirm(List<Entry> entries)
        {
            var held = entries.Where(x => x.TickerDate != null).ToLookup(Key);
            foreach (var entry in entries)
            {
                var id = _identity(entry.Row);
                entry.Left.RemoveAll(x => Copies((x.Ticker, x.Date, id)) <= held[(x.Ticker, x.Date, id)].Count());
                if (entry.UniverseOpen != Open.No && UniverseFile(entry.UniverseDate.Value).Contains((entry.Sid, id)))
                {
                    entry.UniverseOpen = Open.No;
                }
                if (entry.UniverseOpen == Open.Yes)
                {
                    (entry.UniverseDate, entry.UniverseOpen) = (null, Open.No);
                }
            }
            foreach (var same in held.Where(x => x.Any(y => y.TickerOpen != Open.No)))
            {
                var copies = Copies(same.Key);
                foreach (var entry in same.OrderBy(x => x.TickerOpen != Open.No))
                {
                    if (copies-- > 0)
                    {
                        entry.TickerOpen = Open.No;
                    }
                    else if (entry.TickerOpen == Open.Yes)
                    {
                        (entry.File, entry.TickerDate, entry.TickerOpen) = (null, null, Open.No);
                    }
                }
            }
            // A company none of whose outputs arrived is found again: the maps can have changed since
            foreach (var entry in entries.Where(x => x.Undelivered))
            {
                entry.Sid = null;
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
                // The copy its company's subscription reads, of a row whose move was published in part
                if (reader != null && same.FirstOrDefault(x => x.TickerDate == date && CurrentSid(x, map) == reader.Sid) is { } moved)
                {
                    moved.Leave();
                    moved.File = ticker;
                    continue;
                }
                // Its file's ticker can be one another company's row still waits under
                var entry = same.FirstOrDefault(x => x.TickerDate == null && Company(x, map) is var company
                    && (company?.Ticker(date) == ticker || (x.Ticker == ticker && (company == null || reader == null || company.Sid == reader.Sid))));
                if (entry == null)
                {
                    // A second copy for a company that got the row on another day
                    if (reader != null && same.FirstOrDefault(x => x.TickerDate != null && CurrentSid(x, map) == reader.Sid) is { } first)
                    {
                        first.Deliver(ticker, date, Open.No, false);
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
        /// Adds the queued rows no entry has, and the ledger's rows no output has: a run without map files could not tell
        /// that one was delivered under another ticker. A queued row gives a recovered entry Quiver's ticker, and an
        /// undecided one its latest label.
        /// </summary>
        private void Merge(List<Entry> entries, QuiverEquityMap map, DateTime tickerDate)
        {
            foreach (var entry in entries.Where(x => x.Undelivered).ToList())
            {
                entries.Remove(entry);
                var key = (entry.Ticker, _identity(entry.Row));
                if (_added.TryGetValue(key, out var added))
                {
                    (entry.MapDate, entry.Labeled) = (added.MapDate, added.Labeled);
                }
                _added[key] = entry;
            }
            var known = entries.Where(x => !x.Recovered).ToDictionary(x => (x.Ticker, _identity(x.Row)));
            foreach (var entry in entries)
            {
                entry.Aliases.ForEach(x => known.TryAdd((x, _identity(entry.Row)), entry));
            }
            var byId = entries.GroupBy(x => _identity(x.Row)).ToDictionary(x => x.Key, x => x.ToList());
            foreach (var (key, added) in _added)
            {
                if (!known.TryGetValue(key, out var entry))
                {
                    var same = byId.TryGetValue(key.Id, out var entriesOfId) ? entriesOfId : byId[key.Id] = [];
                    var issuer = same.Count == 0 ? null : Company(added, map);
                    var sid = issuer?.Sid;
                    // Quiver can send a row again under another ticker of its company
                    entry = same.FirstOrDefault(x => sid != null ? CurrentSid(x, map) == sid || (Current(x, map) is { } current && IsSame(x, current, issuer)) : Company(x, map) is { } company && (company.Takes(key.Ticker, added.MapDate) || company.Sid == map.User(key.Ticker, tickerDate)?.Sid))
                        // A file is named by its company's ticker of the day, which another company's row can have had
                        ?? same.FirstOrDefault(x => x.Recovered && (x.Ticker == key.Ticker || x.File == key.Ticker)
                            && (sid == null || Owner(x, map) is not { } owner || owner.Sid == sid));
                    if (entry == null)
                    {
                        entries.Add(added);
                        same.Add(added);
                        continue;
                    }
                    Drop(added);
                    if (!entry.Recovered || (sid == null && entry.Sid == null && Company(entry, map) != null))
                    {
                        // Its label can name another company later
                        entry.Aliases.Add(key.Ticker);
                        known[key] = entry;
                        continue;
                    }
                    (entry.Ticker, entry.Recovered) = (key.Ticker, false);
                    (entry.MapDate, entry.Labeled) = (added.MapDate, added.Labeled);
                }
                else if (entry.Sid == null && entry.Ticker == key.Ticker)
                {
                    (entry.MapDate, entry.Labeled) = (added.MapDate, added.Labeled);
                }
            }
        }

        /// <summary>
        /// Joins the entries of a row sent under two tickers of one company, once the maps tell. One whose ticker maps to
        /// nothing on its date is the company's that took the ticker days later, or whose subscription reads both. Each
        /// output keeps its first day.
        /// </summary>
        private void Join(List<Entry> entries, QuiverEquityMap map)
        {
            foreach (var same in entries.GroupBy(x => _identity(x.Row)).Where(x => x.Skip(1).Any()).ToList())
            {
                var companies = same.Select(x => Company(x, map)).Where(x => x != null).ToList();
                string Sid(Entry entry) => CurrentSid(entry, map) ?? (Company(entry, map) ?? companies.FirstOrDefault(x => x.Takes(entry.Ticker, entry.MapDate) || x.Sid == Reader(entry)))?.Sid;
                string Reader(Entry entry) => entry.TickerDate is { } date ? map.User(entry.File, date)?.Sid : null;
                foreach (var company in same.GroupBy(Sid).Where(x => x.Key != null && x.Skip(1).Any()))
                {
                    var kept = company.OrderBy(x => x.UniverseDate ?? DateTime.MaxValue).ThenBy(x => x.TickerDate ?? DateTime.MaxValue).First();
                    foreach (var other in company.Where(x => x != kept && x.UniverseDate == null).ToList())
                    {
                        if (other.TickerDate is { } date)
                        {
                            kept.Deliver(other.File, date, other.TickerOpen, other.Recorded);
                        }
                        kept.Aliases.AddRange(other.Aliases);
                        if (Company(kept, map) == null || kept.Recovered)
                        {
                            if (!kept.Recovered)
                            {
                                kept.Aliases.Add(kept.Ticker);
                            }
                            (kept.Ticker, kept.MapDate, kept.Labeled, kept.Recovered) = (other.Ticker, other.MapDate, other.Labeled, other.Recovered);
                        }
                        else if (!other.Recovered)
                        {
                            kept.Aliases.Add(other.Ticker);
                        }
                        kept.Left.AddRange(other.Left);
                        entries.Remove(other);
                        Drop(other);
                    }
                }
            }
        }

        private void Drop(Entry entry)
        {
            if (entry.Line != null)
            {
                _dropped.Add((entry.LedgerFile, entry.Line));
            }
        }

        /// <summary>
        /// Keeps the fetched rows the ledger lacks for a run with map files
        /// </summary>
        private bool Hold(HashSet<string> ids)
        {
            var known = ReadLedger().Where(x => !x.Recovered && ids.Contains(_identity(x.Row)))
                .SelectMany(x => x.Aliases.Append(x.Ticker).Select(y => (y, _identity(x.Row)))).ToHashSet();
            try
            {
                WriteLedger(_added.Where(x => !known.Contains(x.Key)).Select(x => x.Value));
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverDeliveryQueue.Hold(): Failed to write the ledger");
                return false;
            }
            return true;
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
            var changes = entries.Where(x => x.ToString() != x.Line).ToLookup(x => x.LedgerFile);
            foreach (var name in changes.Select(x => x.Key).Union(_dropped.Select(x => x.File)).ToList())
            {
                var file = changes[name];
                var changed = file.Where(x => x.Line != null).ToDictionary(x => x.Line, x => x.ToString());
                var path = Path.Combine(processedFolder, name);
                var lines = ReadLines(path).Where(x => !_dropped.Contains((name, x))).Select(x => changed.GetValueOrDefault(x, x))
                    .Concat(file.Where(x => x.Line == null).Select(x => x.ToString()).Order(StringComparer.Ordinal));
                File.WriteAllLines(Path.Combine(Directory.CreateDirectory(destinationFolder).FullName, name), lines);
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

            /// <summary>
            /// The other tickers Quiver gave it
            /// </summary>
            public List<string> Aliases { get; init; } = [];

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

            public bool Undelivered => TickerDate == null && UniverseDate == null;

            /// <summary>
            /// Whether a delivered ledger has its day for good. The file it moved from keeps it until then: a publication
            /// that loses the new file and the ledger would leave no trace of its day.
            /// </summary>
            public bool Recorded { get; private set; }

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

            /// <summary>
            /// Adds another delivered copy of it: the first day stays, the other copy leaves
            /// </summary>
            public void Deliver(string file, DateTime date, Open open, bool recorded)
            {
                if (TickerDate == null || date < TickerDate)
                {
                    if (TickerDate != null)
                    {
                        Leave();
                    }
                    (File, TickerDate, TickerOpen, Recorded) = (file, date, open, recorded);
                }
                else if ((file, date) != (File, TickerDate))
                {
                    Left.Add((file, date));
                }
            }

            public static Entry Parse(string line, string file)
            {
                var parts = line.Split(',', 9);
                if (parts.Length < 9 || ParseDate(parts[1]) is not { } mapDate)
                {
                    return null;
                }
                var tickers = parts[0].Replace('|', ',').Split(';');
                var files = parts[6].Replace('|', ',').Split(';');
                return new Entry
                {
                    _file = file,
                    Line = line,
                    Ticker = tickers[0],
                    Aliases = [.. tickers.Skip(1)],
                    MapDate = mapDate,
                    Labeled = ParseDate(parts[2]),
                    Recovered = parts[3].Contains('R'),
                    Unmapped = parts[3].Contains('N'),
                    Recorded = ParseDate(parts[5]) != null && !parts[3].Contains('T'),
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
                return $"{string.Join(';', Aliases.Distinct().Where(x => x != Ticker).Prepend(Ticker)).Replace(',', '|')},{MapDate:yyyyMMdd},{Labeled:yyyyMMdd},{flags},{Sid},{TickerDate:yyyyMMdd},{files.Replace(',', '|')},{UniverseDate:yyyyMMdd},{Row}";
            }
        }
    }
}
