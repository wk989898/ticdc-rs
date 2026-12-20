use `safe_mode`;
-- Only rows 1 and 2 predate the changefeed. Their updates must create them downstream.
insert into t values(3, "third"), (4, "fourth");
-- update non key column
update t set a = "hello2" where id = 1;
update t set a = "world2" where id = 2;
