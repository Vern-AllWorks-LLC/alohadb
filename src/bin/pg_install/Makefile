#-------------------------------------------------------------------------
#
# Makefile for src/bin/pg_install
#
# Copyright (c) 2026, Vern AllWorks LLC (vernallworks.com)
#
# src/bin/pg_install/Makefile
#
#-------------------------------------------------------------------------

PGFILEDESC = "pg_install - install, remove and package extensions"
PGAPPICON=win32

subdir = src/bin/pg_install
top_builddir = ../../..
include $(top_builddir)/src/Makefile.global

override CPPFLAGS := -I$(libpq_srcdir) $(CPPFLAGS)
LDFLAGS_INTERNAL += -L$(top_builddir)/src/fe_utils -lpgfeutils $(libpq_pgport)

OBJS = \
	$(WIN32RES) \
	pg_install.o \
	pi_zip.o

all: pg_install

pg_install: $(OBJS) | submake-libpq submake-libpgport submake-libpgfeutils
	$(CC) $(CFLAGS) $^ $(LDFLAGS) $(LDFLAGS_EX) $(LIBS) -o $@$(X)

install: all installdirs
	$(INSTALL_PROGRAM) pg_install$(X) '$(DESTDIR)$(bindir)/pg_install$(X)'

installdirs:
	$(MKDIR_P) '$(DESTDIR)$(bindir)'

uninstall:
	rm -f '$(DESTDIR)$(bindir)/pg_install$(X)'

clean distclean:
	rm -f pg_install$(X) $(OBJS)
