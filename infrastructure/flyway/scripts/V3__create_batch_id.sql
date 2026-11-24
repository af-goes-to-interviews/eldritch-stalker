CREATE SEQUENCE public.batch_id_seq AS bigint 
    START WITH 1
    INCREMENT BY 1
    NO CYCLE;

GRANT USAGE ON SEQUENCE public.batch_id_seq TO pipeline;