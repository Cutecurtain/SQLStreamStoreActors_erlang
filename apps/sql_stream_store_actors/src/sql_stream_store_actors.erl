%%%-------------------------------------------------------------------
%% @doc Application API for persisted actors.
%%
%% This module does not open a database and does not name a dialect.
%% Boot starts the store, optionally wraps it, starts the cursor
%% adapter against the same database, and passes both handles in.
%% Actor code calls `sql_stream_store:*` and does not branch.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors).

-export([
    start/2,
    stop/1,
    start_link/1,
    command/2,
    open_child/4,
    close_child/2,
    close/1,
    close_stream/2,
    fold/1,
    version/1,
    directory/1,
    which_children/1,
    claim/3,
    shred_tree/2,
    shred_tree/3
]).

-behaviour(application).

start(_StartType, _StartArgs) ->
    sql_stream_store_actors_sup:start_link().

stop(_State) ->
    ok.

start_link(Opts) ->
    sql_stream_store_actors_server:start_link(Opts).

command(Ref, Command) ->
    sql_stream_store_actors_server:command(Ref, Command).

open_child(Pid, ChildId, Module, Args) ->
    sql_stream_store_actors_server:open_child(Pid, ChildId, Module, Args).

close_child(Pid, ChildId) ->
    sql_stream_store_actors_server:close_child(Pid, ChildId).

close(Pid) ->
    sql_stream_store_actors_server:close(Pid).

close_stream(Store, Id) ->
    sql_stream_store_actors_server:close_stream(Store, Id).

fold(Pid) ->
    sql_stream_store_actors_server:fold(Pid).

version(Pid) ->
    sql_stream_store_actors_server:version(Pid).

directory(Pid) ->
    sql_stream_store_actors_server:directory(Pid).

which_children(Pid) ->
    sql_stream_store_actors_server:which_children(Pid).

claim(Store, Id, Opts) ->
    sql_stream_store_actors_server:claim(Store, Id, Opts).

%% Fold the directory, shred every child, then shred this stream.
%% Parent last. A failure leaves the parent readable so a retry can
%% fold it again. `crypto_shred` is idempotent, so a child that was
%% already shredded is not an error. This does not append
%% `child_closed`. A later start of the parent does that.
-spec shred_tree(sql_stream_store:store(), binary()) -> ok | {error, term()}.
shred_tree(Store, Id) when is_binary(Id) ->
    shred_tree(Store, Id, fun sql_stream_store_crypto:crypto_shred/2).

-spec shred_tree(sql_stream_store:store(), binary(), fun((sql_stream_store:store(), binary()) -> ok | {error, term()})) ->
    ok | {error, term()}.
shred_tree(Store, Id, Shred) when is_binary(Id), is_function(Shred, 2) ->
    case sql_stream_store_actors_io:read_forwards(Store, Id, 0) of
        {error, shredded} ->
            Shred(Store, Id);
        {error, _} = Error ->
            Error;
        {ok, Messages, _Tip} ->
            case sql_stream_store_actors_fold:directory(Messages) of
                {error, {fold_failed, _}} = Error ->
                    Error;
                {ok, Directory} ->
                    shred_children(Store, child_ids(Directory), Shred, Id)
            end
    end.

shred_children(_Store, [], Shred, Id) ->
    Shred(_Store, Id);
shred_children(Store, [Child | Rest], Shred, Id) ->
    case shred_tree(Store, Child, Shred) of
        ok ->
            shred_children(Store, Rest, Shred, Id);
        {error, _} = Error ->
            Error
    end.

child_ids(Directory) ->
    Ordered = lists:sort(fun({_, A}, {_, B}) ->
        maps:get(open_version, A, 0) =< maps:get(open_version, B, 0)
    end, maps:to_list(Directory)),
    [ChildId || {ChildId, _} <- Ordered].
