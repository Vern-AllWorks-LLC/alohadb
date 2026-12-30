/*-------------------------------------------------------------------------
 *
 * pg_kafka.h
 *	  Inbound streaming consumers (Kafka protocol and Kinesis API).
 *
 * Copyright (c) 2025-2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_kafka/pg_kafka.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef ALOHADB_KAFKA_H
#define ALOHADB_KAFKA_H

#include "postgres.h"
#include "fmgr.h"
#include "datatype/timestamp.h"
#include "lib/stringinfo.h"

extern int	kafka_poll_interval_ms;
extern char *kafka_database;

/*
 * One configured consumer as read from pg_kafka_consumers, plus the
 * connection state the worker keeps for it between polls.  Lives in the
 * worker's long-lived memory context.
 */
typedef struct KafkaConsumer
{
	int64		consumer_id;
	char	   *name;
	char	   *type;			/* "kafka" or "kinesis" */
	char	   *fingerprint;	/* all settings; a change rebuilds the state */
	int			batch_size;

	/* Kafka */
	char	   *brokers;
	char	   *topic;
	char	   *group_id;
	char	   *offset_reset;

	/* Kinesis */
	char	   *stream;			/* stream ARN or name */
	char	   *region;
	char	   *iterator_type;
	char	   *endpoint;		/* NULL = the regional endpoint */
	char	   *access_key;
	char	   *secret_key;
	char	   *session_token;

	/* Extra settings (jsonb text) */
	char	   *properties;

	void	   *state;			/* kafka_consumer.c / kinesis_consumer.c */
	TimestampTz retry_at;		/* after an error, wait until then */
	int			backoff_ms;		/* doubles per consecutive error, max 60 s */
	bool		seen;			/* still configured in this cycle */
} KafkaConsumer;

pg_noreturn void pg_kafka_worker_main(Datum main_arg);

/* pg_kafka.c: helpers shared by the consumers */
extern Datum kafka_payload_datum(const char *data, size_t len, bool *isnull);
extern void kafka_record_error(KafkaConsumer *c, const char *msg);

/* kafka_consumer.c */
extern void kafka_consumer_poll(KafkaConsumer *c);
extern void kafka_consumer_close(KafkaConsumer *c);
extern bool kafka_client_available(void);

/* kinesis_consumer.c */
extern void kinesis_consumer_poll(KafkaConsumer *c);
extern void kinesis_consumer_close(KafkaConsumer *c);
extern bool kinesis_client_available(void);

#endif							/* ALOHADB_KAFKA_H */
