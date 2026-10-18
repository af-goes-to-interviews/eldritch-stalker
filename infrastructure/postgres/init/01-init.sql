\getenv migrator_password MIGRATOR_PASSWORD

CREATE ROLE migrator
    WITH LOGIN
    PASSWORD :'migrator_password'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;

\getenv pipeline_password PIPELINE_PASSWORD

CREATE ROLE pipeline
    WITH LOGIN
    PASSWORD :'pipeline_password'
    NOSUPERUSER NOCREATEDB NOCREATEROLE NOREPLICATION;

CREATE ROLE silver_writer NOLOGIN;
CREATE ROLE gold_writer NOLOGIN;
CREATE ROLE gold_reader NOLOGIN;

CREATE SCHEMA silver AUTHORIZATION migrator;
CREATE SCHEMA gold AUTHORIZATION migrator;

GRANT USAGE, CREATE ON SCHEMA silver TO silver_writer;

GRANT USAGE ON SCHEMA silver TO gold_writer;
GRANT USAGE, CREATE ON SCHEMA gold TO gold_writer;

GRANT USAGE ON SCHEMA gold TO gold_reader;

GRANT silver_writer, gold_writer, gold_reader TO pipeline;

GRANT USAGE ON SCHEMA silver, gold TO migrator;
