SELECT pg_advisory_xact_lock(hashtext('{gold_table}'), hashtext(%s));
