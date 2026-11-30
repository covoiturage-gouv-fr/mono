const { PHASE_DEVELOPMENT_SERVER } = require("next/constants");

const DEV_PROXY = "/dlk";

/** @type {import('next').NextConfig} */
const nextConfig = {
  pageExtensions: ["js", "jsx", "ts", "tsx"],
  output: "export",
  trailingSlash: true,
  reactStrictMode: true, // Recommended for the `pages` directory, default in `app`.
  images: {
    dangerouslyAllowSVG: true,
    unoptimized: true,
    remotePatterns: [
      {
        protocol: "https",
        hostname: "**",
        port: "",
        pathname: "**",
      },
    ],
  },
};

// En dev, l'API distante refuse l'origine localhost (CORS) : le navigateur appelle /dlk,
// relayé par le serveur Next. Le .env est déjà chargé ici ; Next inline la valeur réécrite.
// Les rewrites sont incompatibles avec output: "export", d'où la sortie retirée en dev.
module.exports = (phase) => {
  const target = process.env.NEXT_PUBLIC_DATALAKE_BASE_URL;
  if (phase !== PHASE_DEVELOPMENT_SERVER || !target?.startsWith("http")) return nextConfig;
  process.env.NEXT_PUBLIC_DATALAKE_BASE_URL = DEV_PROXY;
  const { output: _output, ...devConfig } = nextConfig;
  return {
    ...devConfig,
    rewrites: async () => [{ source: `${DEV_PROXY}/:path*`, destination: `${target}/:path*` }],
  };
};
