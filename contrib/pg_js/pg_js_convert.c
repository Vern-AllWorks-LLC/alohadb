/*-------------------------------------------------------------------------
 *
 * pg_js_convert.c
 *	  Conversions between SQL values and JavaScript values.
 *
 *	  SQL -> JavaScript:
 *	    boolean                    -> boolean
 *	    smallint, integer, real,
 *	    double precision, numeric,
 *	    oid                        -> number
 *	    bigint                     -> number, or BigInt beyond 2^53
 *	    json, jsonb                -> parsed value
 *	    bytea                      -> Uint8Array
 *	    date, timestamp(tz)        -> Date (timestamp without time zone
 *	                                  is read as UTC; +-infinity -> string)
 *	    arrays                     -> (nested) arrays
 *	    composite types            -> objects keyed by attribute name
 *	    anything else              -> its text form
 *	    NULL                       -> null
 *
 *	  JavaScript -> SQL is the reverse; null and undefined give NULL, and
 *	  any other value can also be given as a string in the type's input
 *	  syntax.
 *
 *	  These functions raise SQL errors (ereport), so they must only be
 *	  called where no engine frame of the current runtime would be skipped
 *	  by a longjmp: from the call handler itself, or inside the PG_TRY
 *	  blocks of the native callbacks (pg_js_native.c).
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * IDENTIFICATION
 *	  contrib/pg_js/pg_js_convert.c
 *
 *-------------------------------------------------------------------------
 */
#include "postgres.h"

#include <limits.h>

#include <math.h>

#include "access/htup_details.h"
#include "catalog/pg_type.h"
#include "funcapi.h"
#include "mb/pg_wchar.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/date.h"
#include "utils/fmgroids.h"
#include "utils/datetime.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/typcache.h"

#include "pg_js.h"

#define MAX_SAFE_INTEGER INT64CONST(9007199254740991)
/* milliseconds between 1970-01-01 and 2000-01-01 */
#define PG_EPOCH_MS 946684800000.0

static Oid
base_type(Oid typoid)
{
	/* built-in types are never domains, except information_schema's */
	if (typoid < FirstGenbkiObjectId)
		return typoid;
	return getBaseType(typoid);
}

/* ----------------------------------------------------------------
 * Strings
 * ---------------------------------------------------------------- */

/* A JavaScript string from server-encoded text. */
JSValue
pgjs_new_string(JSContext *ctx, const char *s, size_t len)
{
	JSValue		v;

	if (GetDatabaseEncoding() == PG_UTF8 || GetDatabaseEncoding() == PG_SQL_ASCII)
		v = JS_NewStringLen(ctx, s, len);
	else
	{
		char	   *u = pg_server_to_any(s, (int) len, PG_UTF8);

		v = JS_NewStringLen(ctx, u, strlen(u));
		if (u != s)
			pfree(u);
	}
	pgjs_check_exception(ctx, v);
	return v;
}

/*
 * String(v) as palloc'd server-encoded text.  Errors on embedded NULs and
 * on code points the server encoding cannot represent.
 */
char *
pgjs_to_server_cstring(JSContext *ctx, JSValueConst v, size_t *lenp)
{
	size_t		len;
	const char *s = JS_ToCStringLen2(ctx, &len, v, false);
	char	   *res;
	char	   *conv;

	if (s == NULL)
		pgjs_check_exception(ctx, JS_EXCEPTION);
	if (strlen(s) != len)
	{
		JS_FreeCString(ctx, s);
		ereport(ERROR,
				(errcode(ERRCODE_UNTRANSLATABLE_CHARACTER),
				 errmsg("JavaScript string contains a NUL character, which SQL text cannot hold")));
	}
	res = palloc(len + 1);
	memcpy(res, s, len + 1);
	JS_FreeCString(ctx, s);
	conv = pg_any_to_server(res, (int) len, PG_UTF8);
	if (conv != res)
	{
		pfree(res);
		res = conv;
		len = strlen(conv);
	}
	if (lenp)
		*lenp = len;
	return res;
}

/* ----------------------------------------------------------------
 * SQL -> JavaScript
 * ---------------------------------------------------------------- */

static JSValue
date_from_ms(JSContext *ctx, double ms)
{
	JSValue		v = JS_NewDate(ctx, ms);

	pgjs_check_exception(ctx, v);
	return v;
}

static JSValue
array_to_js(JSContext *ctx, Datum d, Oid elemtype)
{
	ArrayType  *arr = DatumGetArrayTypeP(d);
	int			ndim = ARR_NDIM(arr);
	int		   *dims = ARR_DIMS(arr);
	int16		typlen;
	bool		typbyval;
	char		typalign;
	Datum	   *elems;
	bool	   *nulls;
	int			nelems;
	int			pos = 0;
	JSValue		result;

	if (ndim == 0)
	{
		result = JS_NewArray(ctx);
		pgjs_check_exception(ctx, result);
		return result;
	}
	get_typlenbyvalalign(elemtype, &typlen, &typbyval, &typalign);
	deconstruct_array(arr, elemtype, typlen, typbyval, typalign, &elems, &nulls, &nelems);

	/* build nested arrays dimension by dimension */
	{
		JSValue		stack[MAXDIM];
		int			idx[MAXDIM];
		int			level = 0;

		stack[0] = JS_NewArray(ctx);
		pgjs_check_exception(ctx, stack[0]);
		idx[0] = 0;
		for (;;)
		{
			if (idx[level] == dims[level])
			{
				if (level == 0)
					break;
				JS_SetPropertyUint32(ctx, stack[level - 1], idx[level - 1]++, stack[level]);
				level--;
				continue;
			}
			if (level == ndim - 1)
			{
				JSValue		e = pgjs_datum_to_js(ctx, elems[pos], nulls[pos], elemtype);

				pos++;
				JS_SetPropertyUint32(ctx, stack[level], idx[level]++, e);
			}
			else
			{
				level++;
				stack[level] = JS_NewArray(ctx);
				pgjs_check_exception(ctx, stack[level]);
				idx[level] = 0;
			}
		}
		result = stack[0];
	}
	pfree(elems);
	pfree(nulls);
	return result;
}

JSValue
pgjs_tuple_to_js(JSContext *ctx, HeapTuple tup, TupleDesc desc)
{
	JSValue		obj = JS_NewObject(ctx);

	pgjs_check_exception(ctx, obj);
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		bool		isnull;
		Datum		d;

		if (att->attisdropped)
			continue;
		d = heap_getattr(tup, i + 1, desc, &isnull);
		JS_SetPropertyStr(ctx, obj, NameStr(att->attname),
						  pgjs_datum_to_js(ctx, d, isnull, att->atttypid));
	}
	return obj;
}

static JSValue
composite_to_js(JSContext *ctx, Datum d)
{
	HeapTupleHeader td = DatumGetHeapTupleHeader(d);
	TupleDesc	desc = lookup_rowtype_tupdesc(HeapTupleHeaderGetTypeId(td),
											  HeapTupleHeaderGetTypMod(td));
	HeapTupleData tmptup;
	JSValue		v;

	tmptup.t_len = HeapTupleHeaderGetDatumLength(td);
	ItemPointerSetInvalid(&(tmptup.t_self));
	tmptup.t_tableOid = InvalidOid;
	tmptup.t_data = td;
	v = pgjs_tuple_to_js(ctx, &tmptup, desc);
	ReleaseTupleDesc(desc);
	return v;
}

static JSValue
output_to_js(JSContext *ctx, Datum d, Oid typoid)
{
	Oid			typout;
	bool		isvarlena;
	char	   *s;
	JSValue		v;

	getTypeOutputInfo(typoid, &typout, &isvarlena);
	s = OidOutputFunctionCall(typout, d);
	v = pgjs_new_string(ctx, s, strlen(s));
	pfree(s);
	return v;
}

JSValue
pgjs_datum_to_js(JSContext *ctx, Datum d, bool isnull, Oid typoid)
{
	if (isnull)
		return JS_NULL;
	typoid = base_type(typoid);
	switch (typoid)
	{
		case BOOLOID:
			return JS_NewBool(ctx, DatumGetBool(d));
		case INT2OID:
			return JS_NewInt32(ctx, DatumGetInt16(d));
		case INT4OID:
			return JS_NewInt32(ctx, DatumGetInt32(d));
		case INT8OID:
			{
				int64		i = DatumGetInt64(d);

				if (i >= -MAX_SAFE_INTEGER && i <= MAX_SAFE_INTEGER)
					return JS_NewInt64(ctx, i);
				return JS_NewBigInt64(ctx, i);
			}
		case OIDOID:
			return JS_NewInt64(ctx, (int64) DatumGetObjectId(d));
		case FLOAT4OID:
			return JS_NewFloat64(ctx, DatumGetFloat4(d));
		case FLOAT8OID:
			return JS_NewFloat64(ctx, DatumGetFloat8(d));
		case NUMERICOID:
			{
				char	   *s = OidOutputFunctionCall(F_NUMERIC_OUT, d);
				double		x = strtod(s, NULL);

				pfree(s);
				return JS_NewFloat64(ctx, x);
			}
		case TEXTOID:
		case VARCHAROID:
		case BPCHAROID:
			{
				text	   *t = DatumGetTextPP(d);

				return pgjs_new_string(ctx, VARDATA_ANY(t), VARSIZE_ANY_EXHDR(t));
			}
		case NAMEOID:
			return pgjs_new_string(ctx, NameStr(*DatumGetName(d)), strlen(NameStr(*DatumGetName(d))));
		case JSONBOID:
		case JSONOID:
			{
				char	   *s;
				JSValue		v;

				if (typoid == JSONBOID)
				{
					Jsonb	   *jb = DatumGetJsonbP(d);

					s = JsonbToCString(NULL, &jb->root, VARSIZE(jb));
				}
				else
					s = text_to_cstring(DatumGetTextPP(d));
				if (GetDatabaseEncoding() != PG_UTF8)
					s = pg_server_to_any(s, strlen(s), PG_UTF8);
				v = JS_ParseJSON(ctx, s, strlen(s), "<json>");
				pfree(s);
				pgjs_check_exception(ctx, v);
				return v;
			}
		case BYTEAOID:
			{
				bytea	   *b = DatumGetByteaPP(d);
				JSValue		v = JS_NewUint8ArrayCopy(ctx, (uint8_t *) VARDATA_ANY(b),
													 VARSIZE_ANY_EXHDR(b));

				pgjs_check_exception(ctx, v);
				return v;
			}
		case DATEOID:
			{
				DateADT		dt = DatumGetDateADT(d);

				if (DATE_NOT_FINITE(dt))
					return output_to_js(ctx, d, typoid);
				return date_from_ms(ctx, (double) dt * 86400000.0 + PG_EPOCH_MS);
			}
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			{
				int64		ts = DatumGetInt64(d);

				if (TIMESTAMP_NOT_FINITE(ts))
					return output_to_js(ctx, d, typoid);
				return date_from_ms(ctx, (double) ts / 1000.0 + PG_EPOCH_MS);
			}
		default:
			break;
	}
	{
		Oid			elemtype = get_element_type(typoid);

		if (OidIsValid(elemtype) && get_typlen(typoid) == -1)
			return array_to_js(ctx, d, elemtype);
	}
	if (typoid == RECORDOID || type_is_rowtype(typoid))
		return composite_to_js(ctx, d);
	return output_to_js(ctx, d, typoid);
}

/* ----------------------------------------------------------------
 * JavaScript -> SQL
 * ---------------------------------------------------------------- */

static Datum
input_from_string(JSContext *ctx, JSValueConst v, Oid typoid, int32 typmod)
{
	Oid			typinput;
	Oid			typioparam;
	char	   *s = pgjs_to_server_cstring(ctx, v, NULL);

	getTypeInputInfo(typoid, &typinput, &typioparam);
	return OidInputFunctionCall(typinput, s, typioparam, typmod);
}

static int64
js_integer(JSContext *ctx, JSValueConst v, int64 min, int64 max, const char *tname)
{
	double		x;

	if (JS_ToFloat64(ctx, &x, v) < 0)
		pgjs_check_exception(ctx, JS_EXCEPTION);
	if (!isfinite(x) || x != floor(x))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_TEXT_REPRESENTATION),
				 errmsg("JavaScript number %g is not a valid %s", x, tname)));
	/* 2^63 is not representable as int64; compare in double */
	if (x < (double) min || x >= -(double) min || x > (double) max)
		ereport(ERROR,
				(errcode(ERRCODE_NUMERIC_VALUE_OUT_OF_RANGE),
				 errmsg("value %.0f is out of range for type %s", x, tname)));
	return (int64) x;
}

static void
dims_of(JSContext *ctx, JSValueConst v, int *ndim, int *dims, bool nested)
{
	JSValue		cur = JS_DupValue(ctx, v);

	*ndim = 0;
	while (JS_IsArray(cur))
	{
		int64		len;

		if (*ndim == MAXDIM)
		{
			JS_FreeValue(ctx, cur);
			ereport(ERROR,
					(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
					 errmsg("number of array dimensions exceeds the maximum allowed (%d)", MAXDIM)));
		}
		if (JS_GetLength(ctx, cur, &len) < 0)
		{
			JS_FreeValue(ctx, cur);
			pgjs_check_exception(ctx, JS_EXCEPTION);
		}
		if (len > INT_MAX / 2)
			ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("array too large")));
		dims[(*ndim)++] = (int) len;
		if (!nested || len == 0)
			break;
		{
			JSValue		next = JS_GetPropertyUint32(ctx, cur, 0);

			JS_FreeValue(ctx, cur);
			pgjs_check_exception(ctx, next);
			cur = next;
		}
	}
	JS_FreeValue(ctx, cur);
}

static void
fill_array(JSContext *ctx, JSValueConst v, int level, int ndim, int *dims,
		   Oid elemtype, int32 typmod, Datum *values, bool *nulls, int *pos)
{
	int64		len;

	if (!JS_IsArray(v) || JS_GetLength(ctx, v, &len) < 0 || len != dims[level])
		ereport(ERROR,
				(errcode(ERRCODE_ARRAY_SUBSCRIPT_ERROR),
				 errmsg("multidimensional arrays must have sub-arrays with matching dimensions")));
	for (int i = 0; i < len; i++)
	{
		JSValue		e = JS_GetPropertyUint32(ctx, v, i);

		pgjs_check_exception(ctx, e);
		if (level == ndim - 1)
		{
			values[*pos] = pgjs_js_to_datum(ctx, e, elemtype, typmod, &nulls[*pos]);
			(*pos)++;
		}
		else
			fill_array(ctx, e, level + 1, ndim, dims, elemtype, typmod, values, nulls, pos);
		JS_FreeValue(ctx, e);
	}
}

static Datum
js_to_array(JSContext *ctx, JSValueConst v, Oid elemtype, int32 typmod)
{
	int			ndim;
	int			dims[MAXDIM];
	int			lbs[MAXDIM];
	int			nelems = 1;
	Datum	   *values;
	bool	   *nulls;
	int			pos = 0;
	int16		typlen;
	bool		typbyval;
	char		typalign;
	Oid			ebase = base_type(elemtype);

	/* nested arrays are dimensions, except for json elements */
	dims_of(ctx, v, &ndim, dims, ebase != JSONOID && ebase != JSONBOID);
	for (int i = 0; i < ndim; i++)
	{
		nelems *= dims[i];
		lbs[i] = 1;
	}
	if (nelems == 0)
		return PointerGetDatum(construct_empty_array(elemtype));
	values = palloc(sizeof(Datum) * nelems);
	nulls = palloc(sizeof(bool) * nelems);
	fill_array(ctx, v, 0, ndim, dims, elemtype, typmod, values, nulls, &pos);
	get_typlenbyvalalign(elemtype, &typlen, &typbyval, &typalign);
	return PointerGetDatum(construct_md_array(values, nulls, ndim, dims, lbs,
											  elemtype, typlen, typbyval, typalign));
}

HeapTuple
pgjs_js_to_tuple(JSContext *ctx, JSValueConst v, TupleDesc desc)
{
	Datum	   *values = palloc0(sizeof(Datum) * desc->natts);
	bool	   *nulls = palloc0(sizeof(bool) * desc->natts);
	bool		positional = JS_IsArray(v);
	int			col = 0;

	if (!JS_IsObject(v))
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("a row must be returned as an object (or an array of column values)")));
	for (int i = 0; i < desc->natts; i++)
	{
		Form_pg_attribute att = TupleDescAttr(desc, i);
		JSValue		e;

		if (att->attisdropped)
		{
			nulls[i] = true;
			continue;
		}
		e = positional ? JS_GetPropertyUint32(ctx, v, col++)
			: JS_GetPropertyStr(ctx, v, NameStr(att->attname));
		pgjs_check_exception(ctx, e);
		values[i] = pgjs_js_to_datum(ctx, e, att->atttypid, att->atttypmod, &nulls[i]);
		JS_FreeValue(ctx, e);
	}
	return heap_form_tuple(desc, values, nulls);
}

static Datum
js_to_composite(JSContext *ctx, JSValueConst v, Oid typoid, int32 typmod)
{
	TupleDesc	desc;
	HeapTuple	tup;
	Datum		d;

	if (JS_IsString(v))
		return input_from_string(ctx, v, typoid, typmod);
	if (typoid == RECORDOID && typmod < 0)
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("cannot convert a JavaScript value to an anonymous record type")));
	desc = lookup_rowtype_tupdesc_copy(typoid, typmod);
	tup = pgjs_js_to_tuple(ctx, v, desc);
	d = HeapTupleGetDatum(tup);
	FreeTupleDesc(desc);
	return d;
}

static Datum
js_to_bytea(JSContext *ctx, JSValueConst v)
{
	size_t		len;
	uint8_t    *p = NULL;
	bytea	   *res;

	if (JS_IsObject(v))
	{
		p = JS_GetUint8Array(ctx, &len, v);
		if (p == NULL)
		{
			JS_FreeValue(ctx, JS_GetException(ctx));
			p = JS_GetArrayBuffer(ctx, &len, v);
			if (p == NULL)
			{
				size_t		off,
							elsz;
				JSValue		buf;

				JS_FreeValue(ctx, JS_GetException(ctx));
				buf = JS_GetTypedArrayBuffer(ctx, v, &off, &len, &elsz);
				if (!JS_IsException(buf))
				{
					size_t		blen;
					uint8_t    *b = JS_GetArrayBuffer(ctx, &blen, buf);

					JS_FreeValue(ctx, buf);
					if (b)
						p = b + off;
				}
				JS_FreeValue(ctx, JS_GetException(ctx));
			}
		}
	}
	if (p == NULL && !JS_IsString(v) && JS_IsObject(v))
		ereport(ERROR,
				(errcode(ERRCODE_DATATYPE_MISMATCH),
				 errmsg("bytea values must be given as Uint8Array, ArrayBuffer, a typed array or a string")));
	if (p == NULL)
	{
		/* a string: its UTF-8 bytes */
		const char *s = JS_ToCStringLen2(ctx, &len, v, false);

		if (s == NULL)
			pgjs_check_exception(ctx, JS_EXCEPTION);
		res = palloc(len + VARHDRSZ);
		SET_VARSIZE(res, len + VARHDRSZ);
		memcpy(VARDATA(res), s, len);
		JS_FreeCString(ctx, s);
		return PointerGetDatum(res);
	}
	if (len > MaxAllocSize - VARHDRSZ)
		ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("bytea value too large")));
	res = palloc(len + VARHDRSZ);
	SET_VARSIZE(res, len + VARHDRSZ);
	memcpy(VARDATA(res), p, len);
	return PointerGetDatum(res);
}

static double
date_ms(JSContext *ctx, JSValueConst v)
{
	double		ms;

	if (JS_ToFloat64(ctx, &ms, v) < 0)
		pgjs_check_exception(ctx, JS_EXCEPTION);
	if (!isfinite(ms))
		ereport(ERROR,
				(errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE),
				 errmsg("invalid Date value")));
	return ms;
}

Datum
pgjs_js_to_datum(JSContext *ctx, JSValueConst v, Oid typoid, int32 typmod, bool *isnull)
{
	Oid			btype;
	Datum		d;

	*isnull = false;
	if (JS_IsNull(v) || JS_IsUndefined(v))
	{
		*isnull = true;
		return (Datum) 0;
	}
	btype = base_type(typoid);
	if (btype != typoid)
	{
		/* a domain: convert to the base type, then check the constraints */
		d = pgjs_js_to_datum(ctx, v, btype, typmod, isnull);
		domain_check(d, *isnull, typoid, NULL, NULL);
		return d;
	}

	switch (typoid)
	{
		case BOOLOID:
			if (JS_IsString(v))
				return input_from_string(ctx, v, typoid, typmod);
			return BoolGetDatum(JS_ToBool(ctx, v));
		case INT2OID:
			if (JS_IsNumber(v))
				return Int16GetDatum((int16) js_integer(ctx, v, PG_INT16_MIN, PG_INT16_MAX, "smallint"));
			break;
		case INT4OID:
			if (JS_IsNumber(v))
				return Int32GetDatum((int32) js_integer(ctx, v, PG_INT32_MIN, PG_INT32_MAX, "integer"));
			break;
		case INT8OID:
			if (JS_IsNumber(v))
				return Int64GetDatum(js_integer(ctx, v, PG_INT64_MIN, PG_INT64_MAX, "bigint"));
			break;
		case FLOAT4OID:
		case FLOAT8OID:
			if (JS_IsNumber(v))
			{
				double		x;

				if (JS_ToFloat64(ctx, &x, v) < 0)
					pgjs_check_exception(ctx, JS_EXCEPTION);
				return typoid == FLOAT4OID ? Float4GetDatum((float4) x) : Float8GetDatum(x);
			}
			break;
		case TEXTOID:
			{
				size_t		len;
				char	   *s = pgjs_to_server_cstring(ctx, v, &len);

				return PointerGetDatum(cstring_to_text_with_len(s, (int) len));
			}
		case JSONOID:
		case JSONBOID:
			{
				JSValue		j = JS_JSONStringify(ctx, v, JS_UNDEFINED, JS_UNDEFINED);
				char	   *s;

				pgjs_check_exception(ctx, j);
				if (JS_IsUndefined(j))
				{
					/* functions, symbols: JSON has no such value */
					*isnull = true;
					return (Datum) 0;
				}
				s = pgjs_to_server_cstring(ctx, j, NULL);
				JS_FreeValue(ctx, j);
				if (typoid == JSONOID)
					return PointerGetDatum(cstring_to_text(s));
				return DirectFunctionCall1(jsonb_in, CStringGetDatum(s));
			}
		case BYTEAOID:
			return js_to_bytea(ctx, v);
		case DATEOID:
			if (JS_IsDate(v))
			{
				double		days = floor(date_ms(ctx, v) / 86400000.0) - 10957.0;

				if (days < (double) (DATETIME_MIN_JULIAN - POSTGRES_EPOCH_JDATE) ||
					days >= (double) (DATE_END_JULIAN - POSTGRES_EPOCH_JDATE))
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), errmsg("date out of range")));
				return DateADTGetDatum((DateADT) days);
			}
			break;
		case TIMESTAMPOID:
		case TIMESTAMPTZOID:
			if (JS_IsDate(v))
			{
				double		us = (date_ms(ctx, v) - PG_EPOCH_MS) * 1000.0;
				int64		ts = (int64) rint(us);

				if (!IS_VALID_TIMESTAMP(ts))
					ereport(ERROR, (errcode(ERRCODE_DATETIME_VALUE_OUT_OF_RANGE), errmsg("timestamp out of range")));
				return Int64GetDatum(ts);
			}
			break;
		default:
			{
				Oid			elemtype = get_element_type(typoid);

				if (OidIsValid(elemtype) && JS_IsArray(v))
					return js_to_array(ctx, v, elemtype, typmod);
				if ((typoid == RECORDOID || type_is_rowtype(typoid)) && JS_IsObject(v))
					return js_to_composite(ctx, v, typoid, typmod);
				if (JS_IsObject(v) && !JS_IsDate(v) && !JS_IsArray(v) && !JS_IsFunction(ctx, v))
				{
					/* plain objects into hstore-like types: their JSON text */
					JSValue		j = JS_JSONStringify(ctx, v, JS_UNDEFINED, JS_UNDEFINED);
					Datum		r;

					pgjs_check_exception(ctx, j);
					if (!JS_IsUndefined(j))
					{
						r = input_from_string(ctx, j, typoid, typmod);
						JS_FreeValue(ctx, j);
						return r;
					}
				}
			}
			break;
	}
	if (JS_IsDate(v))
	{
		/* a Date for a non-date type: its ISO-8601 form */
		JSAtom		a = JS_NewAtom(ctx, "toISOString");
		JSValue		iso = JS_Invoke(ctx, v, a, 0, NULL);
		Datum		r;

		JS_FreeAtom(ctx, a);

		pgjs_check_exception(ctx, iso);
		r = input_from_string(ctx, iso, typoid, typmod);
		JS_FreeValue(ctx, iso);
		return r;
	}
	return input_from_string(ctx, v, typoid, typmod);
}
