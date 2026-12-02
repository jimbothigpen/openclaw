import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { collectRootPackageExcludedExtensionDirs } from "./root-package-bundled-plugin-excludes.mjs";

const PLUGIN_ID_RE = /^[a-z0-9][a-z0-9-]*$/u;

function readManifest(pluginDir) {
  const manifestPath = path.join(pluginDir, "openclaw.plugin.json");
  if (!fs.existsSync(manifestPath)) {
    return null;
  }
  return JSON.parse(fs.readFileSync(manifestPath, "utf8"));
}

function collectPluginIdentities(extensionsRoot) {
  return fs
    .readdirSync(extensionsRoot, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => {
      const pluginDir = path.join(extensionsRoot, entry.name);
      const hasPackageJson = fs.existsSync(path.join(pluginDir, "package.json"));
      const manifest = readManifest(pluginDir);
      const manifestId =
        typeof manifest?.id === "string" && manifest.id.length > 0 ? manifest.id : null;
      return {
        dirName: entry.name,
        manifestId,
        providers: manifest?.providers ?? [],
        known: hasPackageJson || manifestId !== null,
      };
    })
    .filter((entry) => entry.known)
    .toSorted((left, right) => left.dirName.localeCompare(right.dirName));
}

/** Resolve public Docker selections to the source directories used by build and prune steps. */
export function resolveDockerPluginSelection(params) {
  const label = params.label ?? "OPENCLAW_EXTENSIONS";
  const selection = typeof params.selection === "string" ? params.selection : "";
  const selectedIds = new Set(
    selection
      .split(/[\s,]+/u)
      .map((entry) => entry.trim())
      .filter(Boolean),
  );
  const plugins = collectPluginIdentities(params.extensionsRoot);
  const resolvedDirs = new Set();
  const providers = new Set(params.providers ?? []);
  for (const plugin of plugins) {
    if (plugin.providers.some((provider) => providers.has(provider))) {
      resolvedDirs.add(plugin.dirName);
    }
  }

  for (const selectedId of selectedIds) {
    if (!PLUGIN_ID_RE.test(selectedId)) {
      throw new Error(`invalid ${label} plugin id: ${selectedId}`);
    }
    const matches = plugins.filter(
      (plugin) => plugin.dirName === selectedId || plugin.manifestId === selectedId,
    );
    if (matches.length === 0) {
      throw new Error(`unknown ${label} plugin id: ${selectedId}`);
    }
    if (matches.length > 1) {
      throw new Error(
        `ambiguous ${label} plugin id: ${selectedId} (${matches
          .map((plugin) => plugin.dirName)
          .join(", ")})`,
      );
    }
    resolvedDirs.add(matches[0].dirName);
  }

  return [...resolvedDirs].toSorted((left, right) => left.localeCompare(right));
}

export function resolveDockerPluginExclusions(params) {
  const excludedDirs = resolveDockerPluginSelection({
    extensionsRoot: params.extensionsRoot,
    selection: params.exclusions ?? "",
    label: "OPENCLAW_EXCLUDE_EXTENSIONS",
  });
  const selectedDirs = new Set(
    resolveDockerPluginSelection({
      extensionsRoot: params.extensionsRoot,
      selection: params.selection ?? "",
      label: "OPENCLAW_EXTENSIONS",
    }),
  );
  const overlap = excludedDirs.filter((dirName) => selectedDirs.has(dirName));
  if (overlap.length > 0) {
    throw new Error(
      `conflicting OPENCLAW_EXTENSIONS and OPENCLAW_EXCLUDE_EXTENSIONS plugin ids: ${overlap.join(", ")}`,
    );
  }
  return excludedDirs;
}

function collectRequiredBundledPluginDirs(params) {
  const excluded = collectRootPackageExcludedExtensionDirs({
    cwd: path.dirname(params.rootPackagePath),
  });
  for (const dirName of params.explicitlyExcluded ?? []) {
    excluded.add(dirName);
  }
  return collectPluginIdentities(params.extensionsRoot)
    .filter(({ dirName }) => {
      if (excluded.has(dirName)) {
        return false;
      }
      const packageJsonPath = path.join(params.extensionsRoot, dirName, "package.json");
      if (!fs.existsSync(packageJsonPath)) {
        return false;
      }
      const packageJson = JSON.parse(fs.readFileSync(packageJsonPath, "utf8"));
      return Object.keys(packageJson.dependencies ?? {}).length > 0;
    })
    .map(({ dirName }) => dirName);
}

if (import.meta.url === pathToFileURL(process.argv[1] ?? "").href) {
  try {
    const params = {
      extensionsRoot: process.argv[2],
      selection: process.argv[3] ?? "",
    };
    let resolved;
    if (process.argv[4] === "--resolve-exclusions") {
      resolved = resolveDockerPluginExclusions({
        extensionsRoot: params.extensionsRoot,
        exclusions: params.selection,
        selection: process.argv[5] ?? "",
      });
    } else {
      resolved = resolveDockerPluginSelection(params);
      if (process.argv[4] === "--required-bundled") {
        const explicitlyExcluded = resolveDockerPluginExclusions({
          extensionsRoot: params.extensionsRoot,
          exclusions: process.env.OPENCLAW_EXCLUDE_EXTENSIONS ?? "",
          selection: params.selection,
        });
        resolved = [
          ...new Set([
            ...resolved,
            ...collectRequiredBundledPluginDirs({
              ...params,
              rootPackagePath: process.argv[5],
              explicitlyExcluded,
            }),
          ]),
        ].toSorted((left, right) => left.localeCompare(right));
      } else if (process.argv[4] === "--required-platform-packages") {
        resolved = [
          ...new Set(
            resolved.flatMap((dirName) => {
              const packageJsonPath = path.join(params.extensionsRoot, dirName, "package.json");
              if (!fs.existsSync(packageJsonPath)) {
                return [];
              }
              const packageJson = JSON.parse(fs.readFileSync(packageJsonPath, "utf8"));
              return packageJson.openclaw?.install?.requiredPlatformPackages ?? [];
            }),
          ),
        ].toSorted((left, right) => left.localeCompare(right));
      }
    }
    if (resolved.length > 0) {
      process.stdout.write(`${resolved.join("\n")}\n`);
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : String(error);
    console.error(`ERROR: ${message}`);
    process.exitCode = 1;
  }
}
