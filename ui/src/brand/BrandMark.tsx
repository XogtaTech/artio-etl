import { useState } from "react";
import { ArtioMark } from "./ArtioMark";

/** The logo, as artwork if it is there and as paths if it is not.
 *
 * The PNG is the real mark and wins when present. It is not in the repository,
 * so the drawn one stands in rather than the rail showing a broken image — and
 * a deployment that forgets the asset still has a logo.
 *
 * Drop the file at ui/public/brand/artio-logo.png and it takes over on the
 * next refresh; nothing else changes.
 *
 * A copy of artio-ingest-ui/src/brand/BrandMark.tsx. The two tools are separate
 * repositories, so there is nowhere shared to put it; if it changes there,
 * change it here. It is twenty-seven lines and one mark for both products is
 * worth that more than a package would be.
 */
export function BrandMark({ height = 24 }: { height?: number }) {
  const [artwork, setArtwork] = useState(true);

  if (!artwork) return <ArtioMark height={height} />;

  return (
    <img
      className="brand-art"
      src="/brand/artio-logo.png"
      alt="Artio Ingest"
      height={height}
      onError={() => setArtwork(false)}
    />
  );
}
