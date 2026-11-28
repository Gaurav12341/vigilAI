// Root ESLint flat config for the Node/TS packages. The console has its own
// Next.js-aware config (services/console/eslint.config.mjs).
import js from "@eslint/js";
import { defineConfig } from "eslint/config";
import tseslint from "typescript-eslint";

export default defineConfig(
  {
    ignores: [
      "**/dist/**",
      "**/node_modules/**",
      "services/console/**",
      "contracts/generated/ts/src/contracts.ts",
      "contracts/codegen/**",
      ".venv/**",
    ],
  },
  js.configs.recommended,
  tseslint.configs.strictTypeChecked,
  {
    languageOptions: {
      parserOptions: { projectService: true, tsconfigRootDir: import.meta.dirname },
    },
  },
  {
    // Plain-JS config files are not part of any tsconfig project.
    files: ["**/*.mjs"],
    extends: [tseslint.configs.disableTypeChecked],
  },
);
