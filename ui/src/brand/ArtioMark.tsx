/** The artio, drawn rather than photographed.
 *
 * A raster logo needs a file per size and per theme and goes soft on a retina
 * rail at 30px. This is the same idea in paths: a fish swimming right, the
 * stream it came from trailing left and breaking into packets. Colours come
 * from the theme, so it is one mark in light and dark rather than two exports
 * that drift apart.
 *
 * Wide rather than square, because that is the shape of the thing: a stream
 * arriving, and something coming out of it.
 */
export function ArtioMark({ height = 30 }: { height?: number }) {
  return (
    <svg
      className="artio-mark"
      height={height}
      width={height * 1.7}
      viewBox="0 0 68 40"
      role="img"
      aria-label="Artio Ingest"
      fill="none"
    >
      {/* The stream: three currents, dissolving into packets upriver. */}
      <g className="artio-stream" strokeWidth="2.6" strokeLinecap="round">
        <path d="M12 13c5-2.5 9 1.5 14-.5" />
        <path d="M10 20.5c6-2.5 11 2.5 17 .5" />
        <path d="M13 28c5-2 8 1 12-.5" />
      </g>
      <g className="artio-packets">
        <rect x="1" y="11.5" width="3.4" height="3.4" rx=".8" />
        <rect x="6" y="18.8" width="3.4" height="3.4" rx=".8" opacity=".75" />
        <rect x="2.4" y="26" width="2.8" height="2.8" rx=".7" opacity=".5" />
      </g>

      {/* The fish: forked tail at the left, nose at the right. */}
      <g className="artio-body">
        <path d="M28 20c5-9 15-12.5 25-10.5 4.2.9 8 3.4 10.4 6.6.9 1.2 1.3 2.3 1.3 3.9
                 0 1.6-.4 2.7-1.3 3.9-2.4 3.2-6.2 5.7-10.4 6.6C43 32.5 33 29 28 20Z" />
        <path d="M28.6 20c-3.6-3.4-8-5.4-13-6 2.2 3.7 2.2 8.3 0 12 5-.6 9.4-2.6 13-6Z" />
        <path className="artio-fin" d="M40 12.2c1.6-3.6 4.4-5.8 8-6.4-1 2.6-1.2 4.8-.6 7Z" />
      </g>
      <circle className="artio-eye" cx="56" cy="17" r="2.1" />
    </svg>
  );
}
