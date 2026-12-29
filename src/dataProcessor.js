// dataProcessor.js
// Utility function for loading and structuring h3 hex data from a parquet fil
//  used as input for map handling. 

import { snappyUncompressor } from 'hysnappy';

/**
 * Load and parse a Parquet file.
 * Low-level function, returns raw data.
 *
 * @param {string} filename - Parquet file path relative to VITE_PATH.
 * @returns {Promise<Array<object>>} Parsed parquet data.
 */
export async function loadParquet(filename) {
  const { asyncBufferFromUrl, parquetQuery } = await import('hyparquet');
  const prefix = import.meta.env.VITE_PATH;
  const url = `${prefix}/${filename}`;
  const nativeFetch = globalThis.fetch;
  const fetchForHyparquet = async (input, init) => {
    if (init?.method !== 'HEAD') {
      return nativeFetch(input, init);
    }

    const headers = new Headers(init.headers);
    headers.set('Range', 'bytes=0-0');
    const response = await nativeFetch(input, {
      ...init,
      method: 'GET',
      headers,
    });
    const contentRange = response.headers.get('Content-Range');
    const byteLength = contentRange?.match(/\/(\d+)$/)?.[1];

    if (!response.ok || !byteLength) {
      throw new Error(`could not determine byte length for ${url}`);
    }

    return new Response(null, {
      status: 200,
      headers: { 'Content-Length': byteLength },
    });
  };
  const file = await asyncBufferFromUrl({
    url,
    fetch: fetchForHyparquet,
  });

  return parquetQuery({
    file,
    compressors: { SNAPPY: snappyUncompressor() }
  });
}

/**
 * Load and structure hex grid data from a Parquet file.
 * Builds a hexStore keyed by 'grid_id' and a list of unique hex IDs.
 *
 * @param {string} parquetFile - Parquet file path relative to VITE_PATH.
 * @returns {Promise<{hexStore: Record<string, object[]>, uniqueHexes: string[]}>}
 */
export async function loadHexData(parquetFile) {
  console.time('LoadParquet TIME:')

  const data = await loadParquet(parquetFile);
  console.timeEnd('LoadParquet TIME:')

  console.time('Create Hex Store TIME:')
  const flags_data = { electric_transmission_lines: [], highway: [], tsunami_zone: [] }
  const hexStore = {};
  data.forEach(d => {
    const id = d['GRID_ID'];

    if (!hexStore[id]) {
      hexStore[id] = [];
    }
    hexStore[id].push(d);

  });

  const uniqueHexes = Object.keys(hexStore);
  console.timeEnd('Create Hex Store TIME:')
  return { hexStore, uniqueHexes, flags_data };
}
