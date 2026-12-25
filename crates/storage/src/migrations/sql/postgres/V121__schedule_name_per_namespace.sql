-- A schedule's name is unique within its namespace, not across the
-- organisation.
--
-- A start with a cron expression names its schedule after the run's workflow
-- id, which is unique within a namespace, as a run's is. Unique within the
-- organisation, the same id in two namespaces would collide. `namespace` is
-- generated from the task template (V024); NULLS NOT DISTINCT keeps the name
-- unique where there is no organisation or no namespace, as V038 did.
--
-- Every existing name is still unique: the old constraint was the stricter.

ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_organization_namespace_name_key;

ALTER TABLE schedules
    ADD CONSTRAINT schedules_organization_namespace_name_key
    UNIQUE NULLS NOT DISTINCT (organization_id, namespace, name);

ALTER TABLE schedules DROP CONSTRAINT IF EXISTS schedules_organization_name_key;
