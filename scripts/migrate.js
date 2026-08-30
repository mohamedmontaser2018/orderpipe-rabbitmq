// Applies migrations/001_init.sql to DATABASE_URL (or a URL passed as argv[2]).
require('dotenv').config();
const fs = require('fs');
const path = require('path');
const { Client } = require('pg');

async function main() {
  const connectionString = process.argv[2] || process.env.DATABASE_URL;
  if (!connectionString) {
    console.error('No connection string. Pass one as an argument or set DATABASE_URL.');
    process.exit(1);
  }
  const sql = fs.readFileSync(path.join(__dirname, '..', 'migrations', '001_init.sql'), 'utf8');
  const client = new Client({ connectionString });
  await client.connect();
  try {
    await client.query(sql);
    console.log(`Migration applied to ${connectionString.replace(/:[^:@]*@/, ':***@')}`);
  } finally {
    await client.end();
  }
}

main().catch((err) => {
  console.error('Migration failed:', err);
  process.exit(1);
});
