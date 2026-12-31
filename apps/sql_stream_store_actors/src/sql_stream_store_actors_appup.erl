%%%-------------------------------------------------------------------
%% @doc Patch relup instructions. Not a boot upgrade.
%% 1.2.0 has no `.appup`. A node on 1.1.0 or 1.0.0 cannot relup to it.
%% 1.2.4 patches 1.2.0, 1.2.1, 1.2.2, and 1.2.3. Do not use 1.2.1. The `.appup`
%% uses `upgrade/0` on the way up and `downgrade/0` on the way down.
%% Do not restart the application for that patch.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_appup).

-export([upgrade/0, downgrade/0]).

-spec upgrade() -> [term()].
upgrade() ->
    instructions().

-spec downgrade() -> [term()].
downgrade() ->
    upgrade().

instructions() ->
    Extra = sql_stream_store_actors_runtime:library_extra(),
    Updated = [
        sql_stream_store_actors,
        sql_stream_store_actors_gen_server,
        sql_stream_store_actors_gen_statem,
        sql_stream_store_actors_supervisor,
        sql_stream_store_actors_tree,
        sql_stream_store_actors_handler,
        sql_stream_store_actors_directory,
        sql_stream_store_actors_upgrade
    ],
    %% soft_purge. A brutal purge kills a process still inside the old
    %% module.
    Loaded = [
        sql_stream_store_actors_sup,
        sql_stream_store_actors_runtime,
        sql_stream_store_actors_fold,
        sql_stream_store_actors_cursor,
        sql_stream_store_actors_cursor_memory,
        sql_stream_store_actors_id,
        sql_stream_store_actors_io,
        sql_stream_store_actors_appup
    ],
    [update(Mod, Extra) || Mod <- Updated] ++ [load(Mod) || Mod <- Loaded].

update(Mod, Extra) ->
    {update, Mod, {advanced, Extra}, soft_purge, soft_purge, []}.

load(Mod) ->
    {load_module, Mod, soft_purge, soft_purge, []}.
