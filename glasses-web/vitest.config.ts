import { defineConfig } from 'vitest/config';

export default defineConfig({
  test: {
    environment: 'jsdom',
    environmentOptions: {
      jsdom: {
        url: 'https://mcp.example.test/minymaton-glasses/',
      },
    },
    include: ['tests/unit/**/*.test.ts'],
  },
});
