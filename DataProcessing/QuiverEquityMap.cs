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
        // One provider per map file set: a provider is never released, so a long replay must not create one a day
        private static readonly Dictionary<string, MapFileResolver> _resolvers = [];

        /// <summary>
        /// The days after a company's delisting that a row may still name it: filings follow a merger's close by days,
        /// while a ticker of a company delisted long before names another one, which may have no map file
        /// </summary>
        public const int DelistedGraceDays = 30;

        private readonly MapFileResolver _resolver;
        private readonly Dictionary<(string, DateTime), QuiverIssuer> _cache = [];

        /// <summary>
        /// Whether map files were found: without them no ticker maps, and none is known to be unmapped
        /// </summary>
        public bool Available => _resolver != null;

        private QuiverEquityMap(MapFileResolver resolver)
        {
            _resolver = resolver;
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
                Log.Trace("QuiverEquityMap.Load(): Map files not available, universe rows stay pending");
                return new QuiverEquityMap(null);
            }
            try
            {
                var key = $"{zip.FullName}|{zip.Length}|{zip.LastWriteTimeUtc.Ticks}";
                if (!_resolvers.TryGetValue(key, out var resolver))
                {
                    IMapFileProvider provider = new LocalZipMapFileProvider();
                    provider.Initialize(new DefaultDataProvider());
                    _resolvers[key] = resolver = provider.Get(AuxiliaryDataKey.EquityUsa);
                }
                return new QuiverEquityMap(resolver);
            }
            catch (Exception e)
            {
                Log.Error(e, "QuiverEquityMap.Load(): Map files could not be read, universe rows stay pending");
                return new QuiverEquityMap(null);
            }
        }

        /// <summary>
        /// The issuer a ticker named on a date
        /// </summary>
        /// <returns>Null when the ticker named no listed equity then, or one delisted over <see cref="DelistedGraceDays"/>
        /// before</returns>
        /// <exception cref="InvalidOperationException">The map files are not available</exception>
        public QuiverIssuer Find(string ticker, DateTime date)
        {
            if (_resolver == null)
            {
                throw new InvalidOperationException("No map files");
            }
            if (!_cache.TryGetValue((ticker, date), out var issuer))
            {
                var mapFile = _resolver.ResolveMapFile(ticker, date);
                // Map files start in 1998: an earlier first date is no listing
                if (mapFile.Any() && mapFile.FirstDate.Year >= 1998 && mapFile.DelistingDate >= date.AddDays(-DelistedGraceDays))
                {
                    var sid = SecurityIdentifier.GenerateEquity(mapFile.FirstDate, mapFile.FirstTicker, Market.USA);
                    issuer = new QuiverIssuer(sid.ToString(), mapFile);
                }
                _cache[(ticker, date)] = issuer;
            }
            return issuer;
        }

        /// <summary>
        /// The ticker file a subscription to a row's company reads on a date, null when none can take it: past its
        /// delisting the company's last ticker, unless another company has it then
        /// </summary>
        /// <param name="issuer">The row's company, null when its ticker does not map</param>
        /// <param name="ticker">The ticker the row names its company by</param>
        /// <param name="date">The row's date in the ticker file</param>
        public string FileTicker(QuiverIssuer issuer, string ticker, DateTime date)
        {
            if (issuer == null)
            {
                return ticker;
            }
            if (issuer.Ticker(date) is { } current)
            {
                return current;
            }
            var last = issuer.LastTicker;
            return Find(last, date) is { } other && other.Sid != issuer.Sid ? null : last;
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
            MapFile.Where(x => x.Date >= from).Select(x => x.MappedSymbol.ToUpperInvariant());
    }
}
