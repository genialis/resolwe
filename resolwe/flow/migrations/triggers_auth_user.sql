-- Rebuild the search vectors of entities, collections and data when a user's
-- username or name changes.
--
-- The search vectors read only these columns of auth_user. Without the condition
-- every login, which updates last_login, would rebuild the search vectors of all
-- objects the user contributed or owns.
--
-- The triggers are in their own file so a migration can recreate them without
-- recreating the other triggers in triggers_entity.sql, triggers_collection.sql
-- and triggers_data.sql, where their functions are: CREATE OR REPLACE TRIGGER
-- locks the table the trigger is on until the migration commits.

CREATE OR REPLACE TRIGGER entity_contributor_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE entity_contributor_aut();

CREATE OR REPLACE TRIGGER entity_owner_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE entity_owner_aut();

CREATE OR REPLACE TRIGGER collection_contributor_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE collection_contributor_aut();

CREATE OR REPLACE TRIGGER collection_owner_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE collection_owner_aut();

CREATE OR REPLACE TRIGGER data_contributor_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE data_contributor_aut();

CREATE OR REPLACE TRIGGER data_owner_aut
    AFTER UPDATE
    ON auth_user
    FOR EACH ROW
    WHEN (
        OLD.username IS DISTINCT FROM NEW.username
        OR OLD.first_name IS DISTINCT FROM NEW.first_name
        OR OLD.last_name IS DISTINCT FROM NEW.last_name
    )
    EXECUTE PROCEDURE data_owner_aut();
