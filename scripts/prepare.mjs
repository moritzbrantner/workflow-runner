import { execFileSync } from "node:child_process";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";

// npm installs devDependencies for Git preparation. Bun skips those dependencies
// for a trusted Git install, so resolve the same compiler version through bunx.
const require = createRequire(import.meta.url);
const { devDependencies } = JSON.parse(readFileSync(new URL("../package.json", import.meta.url)));
const compilerVersion = devDependencies.typescript;
const options = { cwd: new URL("../", import.meta.url), stdio: "inherit" };
const project = ["--project", "tsconfig.json"];

function installedCompiler() {
  try {
    if (require("typescript/package.json").version === compilerVersion) {
      return require.resolve("typescript/bin/tsc");
    }
  } catch (error) {
    if (error.code !== "MODULE_NOT_FOUND") {
      throw error;
    }
  }
  return undefined;
}

const compiler = installedCompiler();
if (compiler) {
  execFileSync(process.execPath, [compiler, ...project], options);
} else if (process.env.npm_config_user_agent?.startsWith("bun/")) {
  execFileSync(
    "bun",
    ["x", "--package", `typescript@${compilerVersion}`, "tsc", ...project],
    options,
  );
} else {
  throw new Error("Install workflow-runner's dev dependencies before preparing the package.");
}
