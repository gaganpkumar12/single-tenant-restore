create sequence if not exists record_revision;
create table if not exists item (
 tenant text not null, id text not null, kind text not null check(kind in ('project','task','comment')),
 parent text, content text not null, version bigint not null default nextval('record_revision'),
 deleted boolean not null default false, primary key(tenant,id),
 foreign key(tenant,parent) references item(tenant,id)
);
create table if not exists restore_job (
 tenant text not null, id uuid not null, state text not null default 'DRAFT',
 created_at timestamptz not null default now(), primary key(tenant,id)
);
create table if not exists stage (
 tenant text not null, job uuid not null, id text not null, kind text not null, parent text, content text not null,
 snapshot_version bigint not null, observed bigint, decision text not null,
 selected boolean not null default false, outcome text,
 primary key(tenant,job,id), foreign key(tenant,job) references restore_job(tenant,id)
);

alter table restore_job add column if not exists mode text not null default 'BEST_EFFORT'
 check (mode in ('BEST_EFFORT','STRICT'));
alter table stage add column if not exists blocked_by text;
alter table stage add column if not exists reviewed_content text;
alter table stage add column if not exists reviewed_deleted boolean;
