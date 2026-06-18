CREATE TABLE IF NOT EXISTS channels (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  ref TEXT NOT NULL UNIQUE,
  title TEXT,
  username TEXT,
  telegram_id INTEGER,
  access_hash TEXT,
  last_scanned_message_id INTEGER,
  last_scan_at TEXT,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS media_jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  channel_ref TEXT NOT NULL,
  message_id INTEGER NOT NULL,
  telegram_media_id TEXT,
  media_kind TEXT NOT NULL,
  mime_type TEXT,
  file_name TEXT,
  file_ext TEXT,
  file_size INTEGER,
  duration_seconds INTEGER,
  width INTEGER,
  height INTEGER,
  date TEXT,
  caption TEXT,
  status TEXT NOT NULL DEFAULT 'pending',
  attempts INTEGER NOT NULL DEFAULT 0,
  error TEXT,
  output_path TEXT,
  part_path TEXT,
  checksum TEXT,
  priority INTEGER NOT NULL DEFAULT 0,
  created_at TEXT NOT NULL,
  updated_at TEXT NOT NULL,
  completed_at TEXT,
  UNIQUE(channel_ref, message_id)
);

CREATE TABLE IF NOT EXISTS download_events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  job_id INTEGER NOT NULL,
  event_type TEXT NOT NULL,
  message TEXT,
  created_at TEXT NOT NULL,
  FOREIGN KEY(job_id) REFERENCES media_jobs(id)
);

CREATE INDEX IF NOT EXISTS idx_media_jobs_status ON media_jobs(status);
CREATE INDEX IF NOT EXISTS idx_media_jobs_channel_status ON media_jobs(channel_ref, status);
CREATE INDEX IF NOT EXISTS idx_media_jobs_duration ON media_jobs(duration_seconds);
CREATE INDEX IF NOT EXISTS idx_media_jobs_date ON media_jobs(date);
