ALTER TABLE agenda_actions ADD COLUMN authority TEXT;
ALTER TABLE agenda_selections ADD COLUMN authority TEXT;
UPDATE agenda_actions SET authority='{"role":"owner"}' WHERE actor='owner';
UPDATE agenda_selections SET authority='{"role":"owner"}' WHERE actor='owner';
