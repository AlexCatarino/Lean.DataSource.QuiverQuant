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
using System.IO;
using System.Linq;
using QuantConnect.Data.Auxiliary;
using QuantConnect.Logging;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// The US Equity a ticker named on a date, from the map files of the data folder
    /// </summary>
    public class QuiverEquityMap
    {
        // The last archive read: a history replay loads the same one for every day
        private static (string Key, Index Index) _last;

        /// <summary>
        /// The days after a company leaves a ticker, delisted or renamed, that a row may still name it: filings follow a
        /// merger's close by days, and Quiver uses a renamed company's old ticker for a while
        /// </summary>
        public const int FormerTickerDays = 30;

        private readonly Index _index;

        /// <summary>
        /// Whether the map files can be read and hold an equity
        /// </summary>
        public bool Available => _index is { BySid.Count: > 0 };

        /// <summary>
        /// Whether the data folder has no map file archive at all, as a store that only writes ticker files. An empty or
        /// unreadable archive is an outage instead.
        /// </summary>
        public bool Missing { get; private init; }

        private QuiverEquityMap(Index index)
        {
            _index = index;
        }

        /// <summary>
        /// The map files of the data folder, unavailable when it has none
        /// </summary>
        public static QuiverEquityMap Load()
        {
            var folder = Path.Combine(Globals.DataFolder, "equity", "usa", "map_files");
            var zip = Directory.Exists(folder) ? new DirectoryInfo(folder).GetFiles("*.zip").MaxBy(x => x.Name) : null;
            if (zip == null)
            {
                Log.Trace("QuiverEquityMap.Load(): No map files");
                return new QuiverEquityMap(null) { Missing = true };
            }
            try
            {
                var key = $"{zip.FullName}|{zip.Length}|{zip.LastWriteTimeUtc.Ticks}";
                if (_last.Key != key)
                {
                    using var stream = zip.OpenRead();
                    _last = (key, new Index(new MapFileResolver(MapFileZipHelper.ReadMapFileZip(stream, Market.USA, SecurityType.Equity))));
                }
                return new QuiverEquityMap(_last.Index);
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverEquityMap.Load(): Map files could not be read, rows stay pending");
                return new QuiverEquityMap(null);
            }
        }

        /// <summary>
        /// The issuer a ticker named on a date, null when none is established. In order: the company using it then, one
        /// delisted under it days before, one listed by then that took it by <paramref name="labeled"/>, and one that
        /// left it for another ticker days before.
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="date">The row's own date</param>
        /// <param name="labeled">When Quiver last labeled the row, where it relabels past rows with later tickers</param>
        public QuiverIssuer Find(string ticker, DateTime date, DateTime? labeled = null) =>
            FindExact(ticker, date, labeled)
            // Quiver names class shares without the dot, as CRDA for CRD.A
            ?? (Available && _index.Classes.TryGetValue(ticker.ToUpperInvariant(), out var classes)
                ? classes.Select(x => FindExact(x, date, labeled)).FirstOrDefault(x => x != null)
                : null);

        private QuiverIssuer FindExact(string ticker, DateTime date, DateTime? labeled)
        {
            if (User(ticker, date) is { } user)
            {
                return user;
            }
            if (!Available || !_index.Uses.TryGetValue(ticker.ToUpperInvariant(), out var uses))
            {
                return null;
            }
            // A company that left the ticker long ago is not evidence of the one meant, even if it is still listed: the
            // map files can lack the ticker's next user, or the ticker can name no equity
            var former = uses.Where(x => x.To < date && x.To >= date.AddDays(-FormerTickerDays)).MaxBy(x => x.To);
            if (former != null && former.To == former.Issuer.MapFile.DelistingDate)
            {
                return former.Issuer;
            }
            // A company listed after the date cannot be the one the row is about
            var next = uses.Where(x => x.From > date && x.From <= labeled && x.Issuer.MapFile.FirstDate <= date).MinBy(x => x.From);
            return (next ?? former)?.Issuer;
        }

        /// <summary>
        /// The issuer using a ticker on a date, whose subscription reads the ticker's file then; null when none does
        /// </summary>
        public QuiverIssuer User(string ticker, DateTime date)
        {
            if (!Available || !_index.Uses.TryGetValue(ticker.ToUpperInvariant(), out var uses))
            {
                return null;
            }
            var users = uses.Where(x => x.From <= date && date <= x.To).Select(x => x.Issuer).ToList();
            if (users.Count < 2)
            {
                return users.FirstOrDefault();
            }
            // Several map files can hold a ticker at once, as a when-issued one: a subscription gets Lean's choice
            var resolved = _index.Resolver.ResolveMapFile(ticker, date);
            return users.FirstOrDefault(x => x.MapFile.Permtick == resolved.Permtick) ?? users[0];
        }

        /// <summary>
        /// The ticker whose file holds a row dated on a day: the one its company's subscription reads then, null once
        /// the company is delisted, and on a day another company reads it too. The file of an unmapped row's own ticker,
        /// null when a company's subscription reads it.
        /// </summary>
        public string FileTicker(string ticker, QuiverIssuer issuer, DateTime date)
        {
            if (issuer != null)
            {
                return IsHandoff(issuer, date) ? null : issuer.Ticker(date);
            }
            ticker = ticker.ToUpperInvariant();
            return Readers(ticker, date).Any() ? null : ticker;
        }

        /// <summary>
        /// The companies whose subscription reads a file's row of a day: those with its ticker, the one that left it the
        /// day before, and one listed later under it as its first
        /// </summary>
        public IEnumerable<QuiverIssuer> Readers(string ticker, DateTime date) =>
            Available && _index.Uses.TryGetValue(ticker, out var uses)
                ? uses.Select(x => x.Issuer).Where(x => x.Ticker(date) == ticker || x.Ticker(date.AddDays(-1)) == ticker)
                : [];

        /// <summary>
        /// Whether an issuer takes its ticker of a day from one that had it the day before and still reads its file
        /// </summary>
        public bool IsHandoff(QuiverIssuer issuer, DateTime date) =>
            issuer.Ticker(date) is { } ticker && Readers(ticker, date).Any(x => x.Sid != issuer.Sid && x.MapFile.FirstDate < date && x.Ticker(date) is { } next && next != ticker);

        /// <summary>
        /// The issuer of a security identifier, null when no map file has it
        /// </summary>
        public QuiverIssuer Issuer(string sid) => sid != null && Available ? _index.BySid.GetValueOrDefault(sid) : null;

        private sealed record Use(QuiverIssuer Issuer, DateTime From, DateTime To);

        private sealed class Index
        {
            public Dictionary<string, List<Use>> Uses { get; } = [];
            public Dictionary<string, QuiverIssuer> BySid { get; } = [];
            // The dotted tickers, by their spelling without the dot
            public Dictionary<string, SortedSet<string>> Classes { get; } = [];
            public MapFileResolver Resolver { get; }

            public Index(MapFileResolver resolver)
            {
                Resolver = resolver;
                foreach (var mapFile in resolver)
                {
                    // Map files start in 1998: an earlier first date is no listing
                    if (!mapFile.Any() || mapFile.FirstDate.Year < 1998)
                    {
                        continue;
                    }
                    var issuer = new QuiverIssuer(SecurityIdentifier.GenerateEquity(mapFile.FirstDate, mapFile.FirstTicker, Market.USA).ToString(), mapFile);
                    BySid[issuer.Sid] = issuer;
                    // A row's ticker is used from the day after the previous row through the row's date
                    var from = mapFile.FirstDate;
                    foreach (var row in mapFile)
                    {
                        var ticker = row.MappedSymbol.ToUpperInvariant();
                        if (!Uses.TryGetValue(ticker, out var uses))
                        {
                            Uses[ticker] = uses = [];
                        }
                        uses.Add(new(issuer, from, row.Date));
                        if (ticker.Contains('.'))
                        {
                            var name = ticker.Replace(".", string.Empty);
                            if (!Classes.TryGetValue(name, out var classes))
                            {
                                Classes[name] = classes = [];
                            }
                            classes.Add(ticker);
                        }
                        from = row.Date.AddDays(1);
                    }
                }
            }
        }
    }

    /// <summary>
    /// A US Equity, by its security identifier and its map file
    /// </summary>
    public record QuiverIssuer(string Sid, MapFile MapFile)
    {
        /// <summary>
        /// The ticker of the equity on a date, null past its map file's end
        /// </summary>
        public string Ticker(DateTime date) =>
            MapFile.GetMappedSymbol(date) is { Length: > 0 } mapped ? mapped.ToUpperInvariant() : null;

        /// <summary>
        /// Whether the equity ever used a ticker
        /// </summary>
        public bool Used(string ticker) => MapFile.Any(x => x.MappedSymbol.Equals(ticker, StringComparison.OrdinalIgnoreCase));

        /// <summary>
        /// Whether the equity took a ticker days after a date. A former ticker is no evidence: another company can have it.
        /// </summary>
        public bool Takes(string ticker, DateTime date)
        {
            var from = MapFile.FirstDate;
            string previous = null;
            foreach (var row in MapFile)
            {
                var renamed = previous != null && !row.MappedSymbol.Equals(previous, StringComparison.OrdinalIgnoreCase);
                if (renamed && from > date && from <= date.AddDays(QuiverEquityMap.FormerTickerDays)
                    && row.MappedSymbol.Equals(ticker, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
                previous = row.MappedSymbol;
                from = row.Date.AddDays(1);
            }
            return false;
        }

        /// <summary>
        /// The equity's last ticker
        /// </summary>
        public string LastTicker => MapFile.Last().MappedSymbol.ToUpperInvariant();
    }
}
