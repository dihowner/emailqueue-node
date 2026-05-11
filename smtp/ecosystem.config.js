module.exports = {
  apps: [
    {
      name: 'email-api',
      script: 'server.js',
      instances: 1,
      autorestart: true,
      max_restarts: 10,
      restart_delay: 3000,
      max_memory_restart: '300M',
      env: {
        NODE_ENV: 'production',
      },
    },
    {
      name: 'email-dispatcher',
      script: 'dispatcher/index.js',
      instances: 1,        // Must be 1 — multiple instances would claim the same rows
      autorestart: true,
      max_restarts: 10,
      restart_delay: 5000,  // Wait 5s before restart to avoid hammering SMTP/DB
      max_memory_restart: '300M',
      env: {
        NODE_ENV: 'production',
      },
    },
  ],
};
