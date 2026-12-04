DO $$ BEGIN
IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname='replicator') THEN
CREATE ROLE replicator WITH LOGIN REPLICATION PASSWORD 'pastebin_sis4_local';
END IF;
END $$;
SELECT pg_create_physical_replication_slot('sis4_replica') WHERE NOT EXISTS (SELECT 1 FROM pg_replication_slots WHERE slot_name='sis4_replica');
