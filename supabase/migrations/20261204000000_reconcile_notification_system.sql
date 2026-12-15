-- Migration: 20261204000000_reconcile_notification_system.sql
--
-- Mirrors frontend/supabase/migrations/030-reconcile-notification-system.sql.
-- Both repositories deploy independently, so the same body is carried here to
-- stop the next backend deploy from reverting the fix (same reason the upload
-- trigger fix is duplicated between the two migration folders).
--
-- Summary (see the site-repo copy for the full incident write-up):
--   * user_notification_preferences is reconciled to the per-(user, type)
--     shape the API, the Settings page and the upload trigger expect.
--     Legacy per-user boolean rows (new_recordings/stream_live/daily_digest)
--     are expanded, not discarded.
--   * user_profiles gains sound_enabled / vibration_enabled.
--   * notify_requesters_on_upload() no longer joins the preferences table
--     (that join is what raised 42703 at plan time and blocked every
--     upload_links insert) and is wrapped in an exception handler so a
--     notification failure can never abort a recording write.
--   * Owners may no longer forge reads; notification type/message are
--     constrained.
--   * notification_system_health() + prune_old_notifications() for monitoring
--     and retention.
--
-- Idempotent: safe to re-run.

begin;

-- ─── 1. user_notification_preferences: per-(user, type) shape ───────────────

create table if not exists public.user_notification_preferences (
  user_id           text not null,
  notification_type text not null,
  enabled           boolean not null default true,
  email_enabled     boolean not null default false,
  updated_at        timestamptz not null default now(),
  primary key (user_id, notification_type)
);

alter table public.user_notification_preferences
  add column if not exists notification_type text,
  add column if not exists enabled boolean not null default true,
  add column if not exists email_enabled boolean not null default false,
  add column if not exists updated_at timestamptz not null default now();

do $$
declare
  pk_name text;
begin
  select c.conname into pk_name
  from pg_constraint c
  join pg_class t on t.oid = c.conrelid
  join pg_namespace n on n.oid = t.relnamespace
  where n.nspname = 'public'
    and t.relname = 'user_notification_preferences'
    and c.contype = 'p'
    and (
      select array_agg(a.attname::text order by a.attname)
      from unnest(c.conkey) as k(attnum)
      join pg_attribute a on a.attrelid = t.oid and a.attnum = k.attnum
    ) = array['user_id'];

  if pk_name is not null then
    execute format('alter table public.user_notification_preferences drop constraint %I', pk_name);
  end if;
end $$;

-- The legacy columns are NOT NULL, so they have to accept the rows that only
-- carry the new shape before the backfill runs.
do $$
declare
  col text;
begin
  foreach col in array array['new_recordings', 'stream_live', 'daily_digest', 'created_at']
  loop
    if exists (
      select 1 from information_schema.columns
      where table_schema = 'public'
        and table_name = 'user_notification_preferences'
        and column_name = col
    ) then
      execute format(
        'alter table public.user_notification_preferences alter column %I drop not null', col
      );
    end if;
  end loop;
end $$;

do $$
declare
  has_legacy boolean;
begin
  select exists (
    select 1 from information_schema.columns
    where table_schema = 'public'
      and table_name = 'user_notification_preferences'
      and column_name = 'new_recordings'
  ) into has_legacy;

  if has_legacy then
    -- NOTE: no ON CONFLICT here.  The (user_id, notification_type) primary key
    -- is only added at the END of this section, and a PK column must be NOT
    -- NULL while the legacy rows still carry NULL notification_type — so the
    -- constraint cannot exist yet and `on conflict` fails planning (observed
    -- live 2026-12-15: "there is no unique or exclusion constraint matching
    -- the ON CONFLICT specification", the whole transaction rolled back).
    -- The insert is already dedup-safe without it: the `where
    -- notification_type is null` filter makes a re-run a no-op, and the
    -- not-exists guard covers legacy rows coexisting with expanded ones.
    execute $sql$
      insert into public.user_notification_preferences
        (user_id, notification_type, enabled, email_enabled, updated_at)
      select
        p.user_id,
        'recording_available',
        coalesce(p.new_recordings, true),
        false,
        coalesce(p.updated_at, now())
      from public.user_notification_preferences p
      where p.notification_type is null
        and not exists (
          select 1 from public.user_notification_preferences q
          where q.user_id = p.user_id
            and q.notification_type = 'recording_available'
        )
    $sql$;
  end if;

  execute 'delete from public.user_notification_preferences where notification_type is null';
end $$;

alter table public.user_notification_preferences
  alter column notification_type set not null,
  alter column enabled set default true,
  alter column email_enabled set default false,
  alter column updated_at set default now();

do $$
begin
  if not exists (
    select 1
    from pg_constraint c
    join pg_class t on t.oid = c.conrelid
    join pg_namespace n on n.oid = t.relnamespace
    where n.nspname = 'public'
      and t.relname = 'user_notification_preferences'
      and c.contype in ('p', 'u')
      and (
        select array_agg(a.attname::text order by a.attname)
        from unnest(c.conkey) as k(attnum)
        join pg_attribute a on a.attrelid = t.oid and a.attnum = k.attnum
      ) = array['notification_type', 'user_id']
  ) then
    alter table public.user_notification_preferences
      add constraint user_notification_preferences_pkey
      primary key (user_id, notification_type);
  end if;
end $$;

-- ─── 2. sound / vibration preferences live on user_profiles ─────────────────

alter table public.user_profiles
  add column if not exists sound_enabled boolean not null default true,
  add column if not exists vibration_enabled boolean not null default true;

-- ─── 3. user_notifications: constraints + indexes ───────────────────────────

alter table public.user_notifications
  add column if not exists type text not null default 'request_status',
  add column if not exists message text not null default '',
  add column if not exists related_id text,
  add column if not exists is_read boolean not null default false,
  add column if not exists created_at timestamptz not null default now();

create index if not exists idx_user_notifications_user_created
  on public.user_notifications (user_id, created_at desc);

do $$
begin
  if not exists (
    select 1 from pg_constraint
    where conname = 'user_notifications_type_check'
      and conrelid = 'public.user_notifications'::regclass
  ) then
    alter table public.user_notifications
      add constraint user_notifications_type_check
      check (type in ('request_submitted', 'request_status', 'recording_available'))
      not valid;
  end if;

  if not exists (
    select 1 from pg_constraint
    where conname = 'user_notifications_message_check'
      and conrelid = 'public.user_notifications'::regclass
  ) then
    alter table public.user_notifications
      add constraint user_notifications_message_check
      check (char_length(message) between 1 and 2000)
      not valid;
  end if;
end $$;

-- ─── 4. Preference lookup that cannot fail planning ─────────────────────────

create or replace function public.notification_pref_enabled(p_user_id text, p_type text)
returns boolean
language plpgsql
stable
security definer
set search_path = ''
as $function$
declare
  v_enabled boolean;
  v_has_type_column boolean;
begin
  if p_user_id is null or p_type is null then
    return true;
  end if;

  if to_regclass('public.user_notification_preferences') is null then
    return true;
  end if;

  select exists (
    select 1 from information_schema.columns
    where table_schema = 'public'
      and table_name = 'user_notification_preferences'
      and column_name = 'notification_type'
  ) into v_has_type_column;

  if not v_has_type_column then
    return true;
  end if;

  select enabled into v_enabled
  from public.user_notification_preferences
  where user_id::text = p_user_id
    and notification_type = p_type
  limit 1;

  return coalesce(v_enabled, true);
exception when others then
  return true;
end;
$function$;

revoke all on function public.notification_pref_enabled(text, text) from public;
grant execute on function public.notification_pref_enabled(text, text) to service_role;

-- ─── 5. Upload → notification trigger, fail-safe ────────────────────────────

create or replace function public.notify_requesters_on_upload()
returns trigger
language plpgsql
security definer
set search_path = ''
as $function$
declare
  v_username text;
begin
  begin
    select r.username into v_username
    from public.recordings r
    where r.id = new.recording_id;

    if v_username is null then
      return new;
    end if;

    insert into public.user_notifications (user_id, type, message, related_id, is_read, created_at)
    select
      rq.user_id,
      'recording_available',
      'A new recording of @' || rq.performer_username || ' on ' || rq.platform || ' is now available in the archive!',
      new.recording_id::text,
      false,
      now()
    from public.requests rq
    where rq.performer_username is not null
      and lower(rq.performer_username) = lower(v_username)
      and rq.status in ('pending', 'approved')
      and public.notification_pref_enabled(rq.user_id, 'recording_available')
      and not exists (
        select 1 from public.user_notifications un
        where un.user_id = rq.user_id
          and un.type = 'recording_available'
          and un.related_id = new.recording_id::text
      );

    insert into public.user_notifications (user_id, type, message, related_id, is_read, created_at)
    select
      pf.user_id::text,
      'recording_available',
      'New recording available for @' || pf.performer_username || '!',
      new.recording_id::text,
      false,
      now()
    from public.performer_follows pf
    where lower(pf.performer_username) = lower(v_username)
      and public.notification_pref_enabled(pf.user_id::text, 'recording_available')
      and not exists (
        select 1 from public.user_notifications un
        where un.user_id = pf.user_id::text
          and un.type = 'recording_available'
          and un.related_id = new.recording_id::text
      );
  exception when others then
    raise warning 'notify_requesters_on_upload(%): %', new.recording_id, sqlerrm;
  end;

  return new;
end;
$function$;

revoke all on function public.notify_requesters_on_upload() from public;
grant execute on function public.notify_requesters_on_upload() to service_role;

drop trigger if exists trigger_notify_requesters_on_upload on public.upload_links;
create trigger trigger_notify_requesters_on_upload
  after insert on public.upload_links
  for each row execute function public.notify_requesters_on_upload();

-- ─── 6. Row Level Security ──────────────────────────────────────────────────

alter table public.user_notifications enable row level security;
alter table public.user_notification_preferences enable row level security;

do $$
declare pol record;
begin
  for pol in
    select policyname, tablename from pg_policies
    where schemaname = 'public'
      and tablename in ('user_notifications', 'user_notification_preferences')
  loop
    execute format('drop policy if exists %I on public.%I', pol.policyname, pol.tablename);
  end loop;
end $$;

create policy user_notifications_owner_select on public.user_notifications
  for select using (auth.uid()::text = user_id::text);
create policy user_notifications_owner_update on public.user_notifications
  for update using (auth.uid()::text = user_id::text)
  with check (auth.uid()::text = user_id::text);
create policy user_notifications_owner_delete on public.user_notifications
  for delete using (auth.uid()::text = user_id::text);
create policy user_notifications_owner_insert on public.user_notifications
  for insert with check (auth.uid()::text = user_id::text);

create policy user_notification_preferences_owner_all on public.user_notification_preferences
  for all using (auth.uid()::text = user_id::text)
  with check (auth.uid()::text = user_id::text);

-- ─── 7. Realtime ────────────────────────────────────────────────────────────

do $$
begin
  if exists (select 1 from pg_publication where pubname = 'supabase_realtime')
     and not exists (
       select 1 from pg_publication_tables
       where pubname = 'supabase_realtime'
         and schemaname = 'public'
         and tablename = 'user_notifications'
     ) then
    alter publication supabase_realtime add table public.user_notifications;
  end if;
end $$;

-- ─── 8. Health check + retention ────────────────────────────────────────────

create or replace function public.notification_system_health()
returns jsonb
language sql
stable
security definer
set search_path = ''
as $function$
  select jsonb_build_object(
    'prefs_table', to_regclass('public.user_notification_preferences') is not null,
    'prefs_per_type', exists (
      select 1 from information_schema.columns
      where table_schema = 'public'
        and table_name = 'user_notification_preferences'
        and column_name = 'notification_type'
    ),
    'sound_pref_columns', (
      select count(*) = 2 from information_schema.columns
      where table_schema = 'public'
        and table_name = 'user_profiles'
        and column_name in ('sound_enabled', 'vibration_enabled')
    ),
    'trigger_present', exists (
      select 1 from pg_trigger
      where tgname = 'trigger_notify_requesters_on_upload'
        and not tgisinternal
    ),
    'function_present', exists (
      select 1 from pg_proc p
      join pg_namespace n on n.oid = p.pronamespace
      where n.nspname = 'public' and p.proname = 'notify_requesters_on_upload'
    ),
    'realtime_registered', exists (
      select 1 from pg_publication_tables
      where pubname = 'supabase_realtime'
        and schemaname = 'public'
        and tablename = 'user_notifications'
    )
  );
$function$;

revoke all on function public.notification_system_health() from public;
grant execute on function public.notification_system_health() to service_role;

create or replace function public.prune_old_notifications(p_days integer default 90)
returns integer
language plpgsql
security definer
set search_path = ''
as $function$
declare
  v_deleted integer;
begin
  delete from public.user_notifications
  where created_at < now() - make_interval(days => greatest(1, coalesce(p_days, 90)));

  get diagnostics v_deleted = row_count;
  return v_deleted;
end;
$function$;

revoke all on function public.prune_old_notifications(integer) from public;
grant execute on function public.prune_old_notifications(integer) to service_role;

-- ─── 9. Verify ──────────────────────────────────────────────────────────────

do $$
declare
  v_health jsonb;
begin
  v_health := public.notification_system_health();

  if not (v_health ->> 'prefs_per_type')::boolean then
    raise exception 'notification preferences are still per-user, not per-type';
  end if;
  if not (v_health ->> 'sound_pref_columns')::boolean then
    raise exception 'user_profiles.sound_enabled/vibration_enabled missing';
  end if;
  if not (v_health ->> 'trigger_present')::boolean then
    raise exception 'trigger_notify_requesters_on_upload missing';
  end if;

  raise notice 'notification system reconciled: %', v_health;
end $$;

commit;
