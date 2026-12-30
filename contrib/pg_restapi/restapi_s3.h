/*-------------------------------------------------------------------------
 *
 * restapi_s3.h
 *	  Minimal S3 client (AWS Signature Version 4 over libcurl) for the
 *	  Storage API's "s3" byte backend.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_restapi/restapi_s3.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef RESTAPI_S3_H
#define RESTAPI_S3_H

#include "nodes/pg_list.h"

/* S3 rules for multipart uploads */
#define S3_MIN_PART_SIZE	((int64) 5 * 1024 * 1024)
#define S3_MAX_PARTS		10000

/* settings (pg_restapi.storage_s3_*) */
extern int	restapi_s3_part_size;	/* kB */

extern void restapi_s3_define_gucs(void);

/* built with libcurl? */
extern bool restapi_s3_available(void);

/* bucket set (the backend may be used, or holds objects) */
extern bool restapi_s3_configured(void);

/* ERROR unless S3 requests can be made (libcurl, bucket, credentials) */
extern void restapi_s3_check_ready(void);

/* pg_restapi.storage_s3_prefix with a trailing '/' (or ""); ERROR if invalid */
extern char *restapi_s3_key_prefix(void);

/* part size in bytes */
extern int64 restapi_s3_part_bytes(void);

/*
 * Object operations.  Keys are full keys (prefix included).  Errors are
 * raised with ERRCODE_CONNECTION_FAILURE when S3 cannot be reached, times
 * out or answers 5xx (retryable), ERRCODE_FEATURE_NOT_SUPPORTED without
 * libcurl, ERRCODE_CONFIG_FILE_ERROR when settings are missing, and
 * ERRCODE_EXTERNAL_ROUTINE_EXCEPTION for other S3 errors.
 */
extern char *restapi_s3_put(const char *key, const char *data, size_t len);
extern bool restapi_s3_head(const char *key, int64 *size);
extern void restapi_s3_get_range(const char *key, int64 off, int64 len, char *buf);
extern void restapi_s3_delete(const char *key);
extern void restapi_s3_delete_many(List *keys);
extern char *restapi_s3_copy(const char *src_key, const char *dst_key, int64 size);

/* multipart uploads; etags is a List of char * (part n = element n-1) */
extern char *restapi_s3_mpu_create(const char *key);
extern char *restapi_s3_mpu_part(const char *key, const char *upload_id, int part,
								 const char *data, size_t len);
extern char *restapi_s3_mpu_part_copy(const char *key, const char *upload_id, int part,
									  const char *src_key, int64 off, int64 len);
extern char *restapi_s3_mpu_complete(const char *key, const char *upload_id, List *etags);
extern void restapi_s3_mpu_abort(const char *key, const char *upload_id);

/* listing, for garbage collection */
typedef struct RestApiS3Entry
{
	char	   *key;
	char	   *time;			/* LastModified / Initiated, ISO 8601 UTC */
	char	   *upload_id;		/* multipart uploads only */
} RestApiS3Entry;

extern List *restapi_s3_list(const char *prefix, const char *start_after, int max_keys,
							 bool *truncated);
extern List *restapi_s3_list_uploads(const char *prefix, int max_uploads);

/* AWS SigV4 signature of a request (exposed for tests) */
extern char *restapi_s3_sigv4(const char *secret, const char *date8, const char *region,
							  const char *string_to_sign);

#endif							/* RESTAPI_S3_H */
