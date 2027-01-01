%%%-------------------------------------------------------------------
%% @doc Patch relup instructions. Not a boot upgrade.
%% 1.2.0 has no `.appup`. A node on 1.1.0 or 1.0.0 cannot relup to it.
%% 1.3.0 upgrades 1.2.5 and 1.2.0. Do not use 1.2.1.
%% The `.appup` uses `upgrade/0` on the way up and `downgrade/0` on the
%% way down. Do not restart the application.
%%
%% Load `sql_stream_store_actors_runtime` before updating the handler.
%% The 1.2.4 handler wraps the domain as `{domain, Domain}`. An older
%% runtime would store that tuple as the domain. The new runtime
%% accepts both the wrap and a bare domain from a handler that has
%% not been updated yet. Downgrade updates the handler first, then
%% loads the older runtime.
%%
%% Upgrade loads io before runtime. The 1.2.5 runtime still calls
%% `read_forwards/3`, which 1.3.0 io still exports. Downgrade loads
%% runtime before io. The 1.3.0 runtime calls `fold_forwards/6`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_appup).

-export([upgrade/0, downgrade/0]).

-spec upgrade() -> [term()].
upgrade() ->
    Extra = sql_stream_store_actors_runtime:library_extra(),
    %% io before runtime. The new runtime calls fold_forwards/6.
    [load(sql_stream_store_actors_io), load(sql_stream_store_actors_runtime)] ++
        [update(Mod, Extra) || Mod <- updated()] ++
        [load(Mod) || Mod <- loaded_rest()].

-spec downgrade() -> [term()].
downgrade() ->
    Extra = sql_stream_store_actors_runtime:library_extra(),
    %% Runtime before io. The 1.3.0 runtime calls fold_forwards/6.
    %% Loading the old io first leaves that call undefined. The 1.3.0
    %% io still exports read_forwards/3, so the old runtime can run
    %% until the old io is loaded.
    [update(Mod, Extra) || Mod <- updated_handler_first()] ++
        [load(sql_stream_store_actors_runtime), load(sql_stream_store_actors_io)] ++
        [load(Mod) || Mod <- loaded_rest()].

updated() ->
    [
        sql_stream_store_actors,
        sql_stream_store_actors_gen_server,
        sql_stream_store_actors_gen_statem,
        sql_stream_store_actors_supervisor,
        sql_stream_store_actors_tree,
        sql_stream_store_actors_handler,
        sql_stream_store_actors_directory,
        sql_stream_store_actors_upgrade
    ].

%% Downgrade: put the handler back on the bare reply before an older
%% runtime is loaded.
updated_handler_first() ->
    [
        sql_stream_store_actors_handler,
        sql_stream_store_actors,
        sql_stream_store_actors_gen_server,
        sql_stream_store_actors_gen_statem,
        sql_stream_store_actors_supervisor,
        sql_stream_store_actors_tree,
        sql_stream_store_actors_directory,
        sql_stream_store_actors_upgrade
    ].

%% soft_purge. A brutal purge kills a process still inside the old
%% module. Runtime is loaded separately so the order is explicit.
loaded_rest() ->
    [
        sql_stream_store_actors_sup,
        sql_stream_store_actors_fold,
        sql_stream_store_actors_cursor,
        sql_stream_store_actors_cursor_memory,
        sql_stream_store_actors_id,
        sql_stream_store_actors_appup
    ].

update(Mod, Extra) ->
    {update, Mod, {advanced, Extra}, soft_purge, soft_purge, []}.

load(Mod) ->
    {load_module, Mod, soft_purge, soft_purge, []}.
