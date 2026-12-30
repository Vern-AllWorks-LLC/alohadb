/*-------------------------------------------------------------------------
 *
 * extension_conflicts.h
 *	  Third-party extensions that collide with parts of AlohaDB.
 *
 * Some widely used third-party extensions define objects (types, access
 * methods, functions) or libraries with the same names as a built-in
 * AlohaDB extension or the core server.  Installing both breaks one or the
 * other, so pg_install refuses such packages and the server refuses to
 * create such extensions or load their libraries while the built-in is
 * present.  When the built-in is an extension, it can be removed with
 * "pg_install --remove" to make room; when it is part of the core server
 * (builtin == NULL), the third-party extension cannot be used.
 *
 * Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
 *
 * src/include/common/extension_conflicts.h
 *
 *-------------------------------------------------------------------------
 */
#ifndef EXTENSION_CONFLICTS_H
#define EXTENSION_CONFLICTS_H

typedef struct ExtensionConflict
{
	const char *extname;		/* third-party extension name */
	const char *libname;		/* its library's base name, or NULL */
	const char *builtin;		/* conflicting built-in extension, or NULL
								 * for the core server */
	const char *reason;			/* what collides */
} ExtensionConflict;

/* Returns the entry for a third-party extension name, or NULL */
extern const ExtensionConflict *find_extension_conflict(const char *extname);

/* Returns the entry for a third-party library base name, or NULL */
extern const ExtensionConflict *find_library_conflict(const char *libname);

/*
 * Iterates over the entries whose built-in is the given extension: returns
 * the next entry after "prev" (NULL to start), or NULL at the end.
 */
extern const ExtensionConflict *next_conflict_for_builtin(const char *builtin,
														  const ExtensionConflict *prev);

#endif							/* EXTENSION_CONFLICTS_H */
