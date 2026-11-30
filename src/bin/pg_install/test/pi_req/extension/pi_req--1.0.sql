CREATE FUNCTION pi_req_answer() RETURNS int LANGUAGE sql AS 'SELECT pi_sql_answer() + 1';
