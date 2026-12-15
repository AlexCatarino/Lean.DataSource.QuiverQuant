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
using QuantConnect.Interfaces;
using QuantConnect.Lean.Engine.DataFeeds;
using QuantConnect.Logging;

namespace QuantConnect.DataProcessing
{
    /// <summary>
    /// The US Equity a ticker named on a date, from the map files of the data folder
    /// </summary>
    public class QuiverEquityMap
    {
        // One index per map file set: a provider is never released, so a long replay must not create one a day
        private static readonly Dictionary<string, Index> _indexes = [];

        /// <summary>
        /// The days after a company's delisting that a row may still name it: filings follow a merger's close by days,
        /// while a ticker of a company delisted long before names another one, which may have no map file
        /// </summary>
        public const int DelistedGraceDays = 30;

        private readonly Index _index;

        /// <summary>
        /// Whether map files were found: without them no ticker maps, and none is known to be unmapped
        /// </summary>
        public bool Available => _index != null;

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
                Log.Trace("QuiverEquityMap.Load(): Map files not available, rows stay pending");
                return new QuiverEquityMap(null);
            }
            try
            {
                var key = $"{zip.FullName}|{zip.Length}|{zip.LastWriteTimeUtc.Ticks}";
                if (!_indexes.TryGetValue(key, out var index))
                {
                    IMapFileProvider provider = new LocalZipMapFileProvider();
                    provider.Initialize(new DefaultDataProvider());
                    _indexes[key] = index = new Index(provider.Get(AuxiliaryDataKey.EquityUsa));
                }
                return new QuiverEquityMap(index);
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverEquityMap.Load(): Map files could not be read, rows stay pending");
                return new QuiverEquityMap(null);
            }
        }

        /// <summary>
        /// The issuer a ticker named on a date: the company using it then, as Lean resolves it, else the one delisted
        /// <see cref="DelistedGraceDays"/> before at most, else the first to use it by <paramref name="labeled"/>, else
        /// the one that left it if still listed
        /// </summary>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="date">The row's own date</param>
        /// <param name="labeled">When Quiver last labeled the row, its upload: a later company of the ticker cannot be
        /// the one it means</param>
        /// <exception cref="InvalidOperationException">The map files are not available</exception>
        public QuiverIssuer Find(string ticker, DateTime date, DateTime? labeled = null)
        {
            if (_index == null)
            {
                throw new InvalidOperationException("No map files");
            }
            if (!_index.Uses.TryGetValue(ticker.ToUpperInvariant(), out var uses))
            {
                return null;
            }
            var current = uses.Where(x => x.From <= date && date <= x.To).Select(x => x.Issuer).ToList();
            if (current.Count > 0)
            {
                // Several map files can hold a ticker at once, as a when-issued one: a subscription gets Lean's choice
                var resolved = _index.Resolver.ResolveMapFile(ticker, date);
                return current.FirstOrDefault(x => x.MapFile.Permtick == resolved.Permtick) ?? current[0];
            }
            // A row names a company delisted days before: a filing follows a merger's close
            var former = uses.Where(x => x.To < date).MaxBy(x => x.To);
            if (former?.To >= date.AddDays(-DelistedGraceDays) && former.To == former.Issuer.MapFile.DelistingDate)
            {
                return former.Issuer;
            }
            // Quiver relabels a past row with the ticker its company took since, or keeps a renamed company's old one
            if (labeled is { } until && uses.Where(x => x.From > date && x.From <= until).MinBy(x => x.From) is { } next)
            {
                return next.Issuer;
            }
            return former?.Issuer.MapFile.DelistingDate > date ? former.Issuer : null;
        }

        /// <summary>
        /// The issuer of a security identifier, null when no map file has it
        /// </summary>
        public QuiverIssuer Issuer(string sid) =>
            (_index ?? throw new InvalidOperationException("No map files")).BySid.GetValueOrDefault(sid);

        /// <summary>
        /// The issuer whose subscription reads a ticker's file on a date, null when none does
        /// </summary>
        public QuiverIssuer Reader(string ticker, DateTime date) =>
            Find(ticker, date) is { } issuer && issuer.Ticker(date) == ticker.ToUpperInvariant() ? issuer : null;

        private sealed record Use(QuiverIssuer Issuer, DateTime From, DateTime To);

        private sealed class Index
        {
            public Dictionary<string, List<Use>> Uses { get; } = [];
            public Dictionary<string, QuiverIssuer> BySid { get; } = [];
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
        /// The equity's last ticker
        /// </summary>
        public string LastTicker => MapFile.Last().MappedSymbol.ToUpperInvariant();

        /// <summary>
        /// The tickers of the equity from a date on
        /// </summary>
        public IEnumerable<string> Tickers(DateTime from) =>
            MapFile.Where(x => x.Date >= from).Select(x => x.MappedSymbol.ToUpperInvariant()).Distinct();
    }
}
