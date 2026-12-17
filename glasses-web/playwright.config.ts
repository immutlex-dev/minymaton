import { defineConfig } from '@playwright/test';

export default defineConfig({
  testDir: './tests/e2e',
  timeout: 30_000,
  use: {
    viewport: { width: 600, height: 600 },
    headless: true,
    launchOptions: {
      executablePath: '/usr/bin/chromium',
    },
  },
});
