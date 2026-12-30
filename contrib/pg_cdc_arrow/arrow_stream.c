/*-------------------------------------------------------------------------
 *
 * arrow_stream.c
 *	  Standard Apache Arrow IPC stream serialization.
 *
 * Writes the Arrow IPC streaming format as published in the Apache Arrow
 * columnar format specification (Apache License 2.0): a Schema message, a
 * RecordBatch message and the end-of-stream marker.  Each message is
 *
 *   0xFFFFFFFF (continuation), int32 metadata length,
 *   FlatBuffers-encoded Message (padded to 8 bytes),
 *   message body (buffers, each padded to 8 bytes).
 *
 * The FlatBuffers encoding follows the public FlatBuffers binary format
 * (tables with vtables, little-endian, unsigned forward offsets) and the
 * Arrow Schema.fbs / Message.fbs definitions.  A tiny front-to-back
 * builder is enough here: every object is written after the object that
 * refers to it, so all offsets point forward.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_cdc_arrow/arrow_stream.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include "catalog/pg_type.h"
#include "lib/stringinfo.h"

#include "arrow_builder.h"

/* Arrow Message.fbs / Schema.fbs constants */
#define ARROW_METADATA_V5		4
#define ARROW_HDR_SCHEMA		1
#define ARROW_HDR_RECORD_BATCH	3

#define ARROW_T_INT				2
#define ARROW_T_FLOATING_POINT	3
#define ARROW_T_BINARY			4
#define ARROW_T_UTF8			5
#define ARROW_T_BOOL			6
#define ARROW_T_TIMESTAMP		10
#define ARROW_T_FIXED_SIZE_LIST	16

#define ARROW_PREC_SINGLE		1
#define ARROW_PREC_DOUBLE		2
#define ARROW_UNIT_MICROSECOND	2

/* ----------------------------------------------------------------
 * Minimal front-to-back FlatBuffers builder
 * ---------------------------------------------------------------- */
typedef struct FbField
{
	int			id;				/* field id in the schema */
	int			size;			/* 1, 2, 4 or 8; 4 for offsets */
	bool		is_offset;		/* uoffset to a later object */
	uint64		value;			/* scalar value */
	int			slot;			/* out: absolute position of the field */
} FbField;

static void
fb_pad(StringInfo b, int align)
{
	while (b->len % align != 0)
		appendStringInfoChar(b, '\0');
}

static void
fb_put(StringInfo b, int pos, const void *v, int n)
{
	memcpy(b->data + pos, v, n);
}

static void
fb_append_le(StringInfo b, uint64 v, int n)
{
	for (int i = 0; i < n; i++)
		appendStringInfoChar(b, (char) ((v >> (8 * i)) & 0xff));
}

/* point the uoffset at slot to target (which lies after it) */
static void
fb_patch(StringInfo b, int slot, int target)
{
	uint32		off = (uint32) (target - slot);

	Assert(target > slot);
	fb_put(b, slot, &off, 4);
}

/*
 * Write a table (vtable first, then the table) with the given fields.
 * Fields are placed largest first so they stay aligned; the table start is
 * 8-aligned.  Offset fields get their slot positions in fields[i].slot, to
 * be patched once the referenced objects are written.  Returns the table
 * position.
 */
static int
fb_table(StringInfo b, FbField *fields, int n)
{
	int			nslots = 0;
	int			order[16];
	int			fieldpos[16];
	int			off = 4;		/* after the soffset to the vtable */
	int			tablesize;
	int			vt_pos;
	int			t_pos;
	int32		soff;

	Assert(n <= 16);
	for (int i = 0; i < n; i++)
	{
		order[i] = i;
		nslots = Max(nslots, fields[i].id + 1);
	}
	/* sort by size, largest first (insertion sort, n is tiny) */
	for (int i = 1; i < n; i++)
		for (int j = i; j > 0 && fields[order[j]].size > fields[order[j - 1]].size; j--)
		{
			int			t = order[j];

			order[j] = order[j - 1];
			order[j - 1] = t;
		}
	for (int k = 0; k < n; k++)
	{
		FbField    *f = &fields[order[k]];

		off = TYPEALIGN(f->size, off);
		fieldpos[order[k]] = off;
		off += f->size;
	}
	tablesize = TYPEALIGN(4, off);

	/* vtable: u16 vtable size, u16 table size, u16 per field slot */
	fb_pad(b, 2);
	vt_pos = b->len;
	fb_append_le(b, 4 + 2 * nslots, 2);
	fb_append_le(b, tablesize, 2);
	for (int s = 0; s < nslots; s++)
	{
		uint16		v = 0;

		for (int i = 0; i < n; i++)
			if (fields[i].id == s)
				v = (uint16) fieldpos[i];
		fb_append_le(b, v, 2);
	}

	/* table, 8-aligned */
	fb_pad(b, 8);
	t_pos = b->len;
	soff = t_pos - vt_pos;		/* vtable = table - soffset */
	enlargeStringInfo(b, tablesize);
	memset(b->data + t_pos, 0, tablesize);
	b->len += tablesize;
	b->data[b->len] = '\0';
	fb_put(b, t_pos, &soff, 4);
	for (int i = 0; i < n; i++)
	{
		int			pos = t_pos + fieldpos[i];

		fields[i].slot = pos;
		if (!fields[i].is_offset)
		{
			uint64		v = fields[i].value;

			for (int k = 0; k < fields[i].size; k++)
				b->data[pos + k] = (char) ((v >> (8 * k)) & 0xff);
		}
	}
	return t_pos;
}

/* string: u32 length, bytes, NUL */
static int
fb_string(StringInfo b, const char *s)
{
	int			pos;
	int			len = strlen(s);

	fb_pad(b, 4);
	pos = b->len;
	fb_append_le(b, len, 4);
	appendBinaryStringInfo(b, s, len);
	appendStringInfoChar(b, '\0');
	return pos;
}

/* vector of n uoffsets; element i is at pos + 4 + 4 * i (patch later) */
static int
fb_offset_vector(StringInfo b, int n)
{
	int			pos;

	fb_pad(b, 4);
	pos = b->len;
	fb_append_le(b, n, 4);
	for (int i = 0; i < n; i++)
		fb_append_le(b, 0, 4);
	return pos;
}

/* vector of n structs of two int64 (FieldNode / Buffer), data 8-aligned */
static int
fb_pair_vector(StringInfo b, const int64 *pairs, int n)
{
	int			pos;

	while ((b->len + 4) % 8 != 0)
		appendStringInfoChar(b, '\0');
	pos = b->len;
	fb_append_le(b, n, 4);
	for (int i = 0; i < 2 * n; i++)
		fb_append_le(b, (uint64) pairs[i], 8);
	return pos;
}

/* ----------------------------------------------------------------
 * Schema
 * ---------------------------------------------------------------- */

/* Write the type table of a column; returns its position */
static int
write_type_table(StringInfo b, ArrowColumnBuffer *cb, Oid typoid,
				 int *type_type, int *tz_slot)
{
	FbField		f[2];

	*tz_slot = -1;
	switch (cb->type_id)
	{
		case ARROW_TYPE_BOOL:
			*type_type = ARROW_T_BOOL;
			return fb_table(b, f, 0);
		case ARROW_TYPE_INT32:
		case ARROW_TYPE_INT64:
			*type_type = ARROW_T_INT;
			f[0] = (FbField) {.id = 0, .size = 4,
				.value = cb->type_id == ARROW_TYPE_INT32 ? 32 : 64};
			f[1] = (FbField) {.id = 1, .size = 1, .value = 1};	/* is_signed */
			return fb_table(b, f, 2);
		case ARROW_TYPE_FLOAT32:
		case ARROW_TYPE_FLOAT64:
			*type_type = ARROW_T_FLOATING_POINT;
			f[0] = (FbField) {.id = 0, .size = 2,
				.value = cb->type_id == ARROW_TYPE_FLOAT32 ? ARROW_PREC_SINGLE : ARROW_PREC_DOUBLE};
			return fb_table(b, f, 1);
		case ARROW_TYPE_UTF8:
			*type_type = ARROW_T_UTF8;
			return fb_table(b, f, 0);
		case ARROW_TYPE_BINARY:
			*type_type = ARROW_T_BINARY;
			return fb_table(b, f, 0);
		case ARROW_TYPE_TIMESTAMP_USEC:
			{
				int			pos;

				*type_type = ARROW_T_TIMESTAMP;
				f[0] = (FbField) {.id = 0, .size = 2, .value = ARROW_UNIT_MICROSECOND};
				if (typoid == TIMESTAMPTZOID)
				{
					f[1] = (FbField) {.id = 1, .size = 4, .is_offset = true};
					pos = fb_table(b, f, 2);
					*tz_slot = f[1].slot;
				}
				else
					pos = fb_table(b, f, 1);	/* no time zone: local time */
				return pos;
			}
		case ARROW_TYPE_FIXED_SIZE_LIST_FLOAT32:
			*type_type = ARROW_T_FIXED_SIZE_LIST;
			f[0] = (FbField) {.id = 0, .size = 4, .value = (uint64) Max(cb->list_size, 1)};
			return fb_table(b, f, 1);
	}
	*type_type = ARROW_T_UTF8;
	return fb_table(b, f, 0);
}

/*
 * Write a Field table: name, nullable, type, children (always present: an
 * empty vector for non-nested types).  Returns its position.
 */
static int
write_field(StringInfo b, const char *name, ArrowColumnBuffer *cb, Oid typoid)
{
	FbField		f[5];
	int			pos;
	int			type_type = 0;
	int			p;
	int			tz_slot;
	bool		is_list = (cb != NULL && cb->type_id == ARROW_TYPE_FIXED_SIZE_LIST_FLOAT32);

	f[0] = (FbField) {.id = 0, .size = 4, .is_offset = true};	/* name */
	f[1] = (FbField) {.id = 1, .size = 1, .value = 1};			/* nullable */
	f[2] = (FbField) {.id = 2, .size = 1};						/* type_type */
	f[3] = (FbField) {.id = 3, .size = 4, .is_offset = true};	/* type */
	f[4] = (FbField) {.id = 5, .size = 4, .is_offset = true};	/* children */

	/* type_type is only known after writing the type; patch it then */
	pos = fb_table(b, f, 5);

	p = fb_string(b, name);
	fb_patch(b, f[0].slot, p);

	if (cb != NULL)
		p = write_type_table(b, cb, typoid, &type_type, &tz_slot);
	else
	{
		/* the Float32 child of a FixedSizeList */
		FbField		ft[1] = {{.id = 0, .size = 2, .value = ARROW_PREC_SINGLE}};

		type_type = ARROW_T_FLOATING_POINT;
		tz_slot = -1;
		p = fb_table(b, ft, 1);
	}
	b->data[f[2].slot] = (char) type_type;
	fb_patch(b, f[3].slot, p);
	if (tz_slot >= 0)
		fb_patch(b, tz_slot, fb_string(b, "UTC"));

	if (is_list)
	{
		int			v = fb_offset_vector(b, 1);

		fb_patch(b, f[4].slot, v);
		fb_patch(b, v + 4, write_field(b, "item", NULL, FLOAT4OID));
	}
	else
		fb_patch(b, f[4].slot, fb_offset_vector(b, 0));

	return pos;
}

/* Wrap a FlatBuffers Message into an encapsulated IPC message */
static void
emit_message(StringInfo out, StringInfo meta, StringInfo body)
{
	uint32		cont = 0xFFFFFFFF;
	int32		len;

	fb_pad(meta, 8);
	len = meta->len;
	appendBinaryStringInfo(out, (const char *) &cont, 4);
	appendBinaryStringInfo(out, (const char *) &len, 4);
	appendBinaryStringInfo(out, meta->data, meta->len);
	if (body)
		appendBinaryStringInfo(out, body->data, body->len);
}

/* Message table header: version, header_type, header (patched), bodyLength */
static int
write_message(StringInfo meta, int header_type, int64 body_len, int *header_slot)
{
	FbField		f[4];
	int			pos;

	f[0] = (FbField) {.id = 0, .size = 2, .value = ARROW_METADATA_V5};
	f[1] = (FbField) {.id = 1, .size = 1, .value = (uint64) header_type};
	f[2] = (FbField) {.id = 2, .size = 4, .is_offset = true};
	f[3] = (FbField) {.id = 3, .size = 8, .value = (uint64) body_len};
	pos = fb_table(meta, f, 4);
	*header_slot = f[2].slot;
	return pos;
}

static void
write_schema_message(StringInfo out, ArrowBatchBuilder *builder)
{
	StringInfoData meta;
	int			hslot;
	int			msg;
	int			schema;
	int			fields;
	FbField		sf[2];

	initStringInfo(&meta);
	fb_append_le(&meta, 0, 4);	/* root uoffset, patched below */
	msg = write_message(&meta, ARROW_HDR_SCHEMA, 0, &hslot);
	fb_patch(&meta, 0, msg);

	sf[0] = (FbField) {.id = 0, .size = 2, .value = 0};		/* little endian */
	sf[1] = (FbField) {.id = 1, .size = 4, .is_offset = true};	/* fields */
	schema = fb_table(&meta, sf, 2);
	fb_patch(&meta, hslot, schema);

	fields = fb_offset_vector(&meta, builder->ncols);
	fb_patch(&meta, sf[1].slot, fields);
	for (int i = 0; i < builder->ncols; i++)
		fb_patch(&meta, fields + 4 + 4 * i,
				 write_field(&meta, builder->col_names[i], &builder->columns[i],
							 builder->col_type_oids[i]));

	emit_message(out, &meta, NULL);
	pfree(meta.data);
}

/* ----------------------------------------------------------------
 * RecordBatch
 * ---------------------------------------------------------------- */

/* append one buffer to the body, 8-aligned; record (offset, length) */
static void
add_buffer(StringInfo body, int64 *bufs, int *nbufs, const char *data, int len)
{
	bufs[2 * *nbufs] = body->len;
	bufs[2 * *nbufs + 1] = len;
	(*nbufs)++;
	if (len > 0)
		appendBinaryStringInfo(body, data, len);
	fb_pad(body, 8);
}

static void
write_batch_message(StringInfo out, ArrowBatchBuilder *builder)
{
	int			n = builder->nrows;
	int			maxnodes = 2 * builder->ncols;
	int64	   *nodes = palloc0(sizeof(int64) * 2 * maxnodes);
	int64	   *bufs = palloc0(sizeof(int64) * 2 * 3 * maxnodes);
	int			nnodes = 0;
	int			nbufs = 0;
	int			validity_len = (n + 7) / 8;
	StringInfoData body;
	StringInfoData meta;
	FbField		rf[3];
	int			hslot;
	int			msg;
	int			rb;

	initStringInfo(&body);
	for (int i = 0; i < builder->ncols; i++)
	{
		ArrowColumnBuffer *cb = &builder->columns[i];

		nodes[2 * nnodes] = n;
		nodes[2 * nnodes + 1] = cb->null_count;
		nnodes++;
		add_buffer(&body, bufs, &nbufs, cb->validity_buf.data,
				   Min(validity_len, cb->validity_buf.len));

		switch (cb->type_id)
		{
			case ARROW_TYPE_UTF8:
			case ARROW_TYPE_BINARY:
				add_buffer(&body, bufs, &nbufs, cb->offsets_buf.data, cb->offsets_buf.len);
				add_buffer(&body, bufs, &nbufs, cb->data_buf.data, cb->data_buf.len);
				break;
			case ARROW_TYPE_FIXED_SIZE_LIST_FLOAT32:
				{
					/* child Float32 array: n * list_size values, no nulls */
					int			nchild = n * Max(cb->list_size, 1);
					int			cvlen = (nchild + 7) / 8;
					char	   *allvalid = palloc(Max(cvlen, 1));

					memset(allvalid, 0xff, Max(cvlen, 1));
					nodes[2 * nnodes] = nchild;
					nodes[2 * nnodes + 1] = 0;
					nnodes++;
					add_buffer(&body, bufs, &nbufs, allvalid, cvlen);
					add_buffer(&body, bufs, &nbufs, cb->data_buf.data,
							   Min(cb->data_buf.len, nchild * 4));
					pfree(allvalid);
				}
				break;
			default:
				add_buffer(&body, bufs, &nbufs, cb->data_buf.data, cb->data_buf.len);
				break;
		}
	}

	initStringInfo(&meta);
	fb_append_le(&meta, 0, 4);
	msg = write_message(&meta, ARROW_HDR_RECORD_BATCH, body.len, &hslot);
	fb_patch(&meta, 0, msg);

	rf[0] = (FbField) {.id = 0, .size = 8, .value = (uint64) n};	/* length */
	rf[1] = (FbField) {.id = 1, .size = 4, .is_offset = true};		/* nodes */
	rf[2] = (FbField) {.id = 2, .size = 4, .is_offset = true};		/* buffers */
	rb = fb_table(&meta, rf, 3);
	fb_patch(&meta, hslot, rb);
	fb_patch(&meta, rf[1].slot, fb_pair_vector(&meta, nodes, nnodes));
	fb_patch(&meta, rf[2].slot, fb_pair_vector(&meta, bufs, nbufs));

	emit_message(out, &meta, &body);

	pfree(meta.data);
	pfree(body.data);
	pfree(nodes);
	pfree(bufs);
}

/*
 * arrow_ipc_write_stream
 *		Append a complete Arrow IPC stream (schema, one record batch,
 *		end-of-stream marker) for the builder's rows.  Each logical
 *		decoding message is therefore readable on its own by any Arrow
 *		IPC stream reader.
 */
void
arrow_ipc_write_stream(StringInfo out, ArrowBatchBuilder *builder)
{
	uint32		eos[2] = {0xFFFFFFFF, 0};

	write_schema_message(out, builder);
	write_batch_message(out, builder);
	appendBinaryStringInfo(out, (const char *) eos, sizeof(eos));
}
