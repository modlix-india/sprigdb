//! What is left of the lookup indexes: [`publish`], the wait for every
//! gateway of a DC to load a tenant's new catalog version (the DDL barrier
//! and MongoDB's publication use it). The MariaDB lookup tables, their
//! consistent-lookup writes, routing, builds and admin are gone with the
//! MariaDB data path (SE1710).

pub mod publish;
