%%%-------------------------------------------------------------------
%% @doc Shared setup for the in-memory cases.
%% @end
%%%-------------------------------------------------------------------

-module(actors_ct).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    set_world/1,
    set_skip/1,
    take_skip/0,
    store/0,
    stop_store/1,
    trace/1,
    start/3,
    start/2,
    kill/1,
    wait_dead/1,
    wait_name/1,
    wait/1,
    messages/2,
    types/2,
    body/1,
    count_type/3
]).

%% A dialect, wrapper, or HAL run sets this before the suite builds a
%% world. The common suite leaves it unset and stays on the in-memory
%% store. This module still does not name a dialect, HAL, or HTTP.
set_world(Fun) when is_function(Fun, 0) ->
    persistent_term:put({?MODULE, world}, Fun),
    ok;
set_world(undefined) ->
    _ = persistent_term:erase({?MODULE, world}),
    ok.

%% A hook sets this before `init_per_testcase`. The suite returns
%% `{skip, Reason}`. The hook's own skip tuple is not accepted here.
set_skip(Reason) ->
    persistent_term:put({?MODULE, skip}, Reason),
    ok.

take_skip() ->
    case persistent_term:get({?MODULE, skip}, undefined) of
        undefined ->
            undefined;
        Reason ->
            _ = persistent_term:erase({?MODULE, skip}),
            Reason
    end.

store() ->
    case persistent_term:get({?MODULE, world}, undefined) of
        Fun when is_function(Fun, 0) ->
            Fun();
        undefined ->
            in_memory_store()
    end.

in_memory_store() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_in_memory),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    Store = sql_stream_store:store(sql_stream_store_in_memory_store, Pid),
    {ok, Cursor} = sql_stream_store_actors_cursor_memory:start_link(),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    #{store => Store, cursor => Cursor, pid => Pid}.

stop_store(#{stop := Stop} = World) when is_function(Stop, 1) ->
    Stop(World);
stop_store(#{pid := Pid}) ->
    try sql_stream_store_in_memory_store:dispose(Pid) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

trace(#{store := Inner} = World) ->
    {ok, Traced} = actors_trace:start(Inner),
    World#{store => Traced, inner => Inner}.

start(World, Id, Module) ->
    start(World, #{id => Id, module => Module}).

start(#{store := Store, cursor := Cursor}, Opts) ->
    sql_stream_store_actors:start_link(Opts#{store => Store, cursor => Cursor}).

%% `exit(Pid, kill)` does not cross a trapping supervisor, and killing a
%% child first makes that supervisor restart it. Collect the link tree,
%% unlink the caller from every pid in it, drop global names, then kill
%% trappers before the workers they would restart.
kill(Pid) when is_pid(Pid) ->
    Pids = collect([Pid], sets:from_list([self()]), []),
    lists:foreach(fun unlink/1, Pids),
    lists:foreach(fun unregister_held/1, Pids),
    {Trappers, Others} = lists:partition(fun traps_exit/1, Pids),
    lists:foreach(fun(P) -> exit(P, kill) end, Trappers),
    lists:foreach(fun wait_dead/1, Trappers),
    lists:foreach(fun unregister_held/1, Pids),
    lists:foreach(fun(P) -> exit(P, kill) end, Others),
    lists:foreach(fun wait_dead/1, Others),
    lists:foreach(fun unregister_held/1, Pids),
    ok.

collect([], _Seen, Acc) ->
    Acc;
collect([Pid | Rest], Seen, Acc) ->
    case sets:is_element(Pid, Seen) orelse not is_pid(Pid) orelse not is_process_alive(Pid) of
        true ->
            collect(Rest, Seen, Acc);
        false ->
            Seen1 = sets:add_element(Pid, Seen),
            collect(links(Pid) ++ Rest, Seen1, [Pid | Acc])
    end.

traps_exit(Pid) ->
    case process_info(Pid, trap_exit) of
        {trap_exit, true} ->
            true;
        _ ->
            false
    end.

unregister_held(Pid) ->
    lists:foreach(fun(Name) ->
        case global:whereis_name(Name) of
            Pid ->
                global:unregister_name(Name);
            _ ->
                ok
        end
    end, global:registered_names()).

links(Pid) ->
    case process_info(Pid, links) of
        {links, Linked} ->
            [P || P <- Linked, is_pid(P)];
        _ ->
            []
    end.

wait_dead(Pid) ->
    wait(fun() -> not is_process_alive(Pid) end).

wait_name(Id) ->
    wait(fun() -> global:whereis_name(Id) =:= undefined end).

wait(Fun) ->
    wait(Fun, 50).

wait(Fun, 0) ->
    Fun();
wait(Fun, N) ->
    case Fun() of
        true ->
            true;
        false ->
            timer:sleep(20),
            wait(Fun, N - 1)
    end.

messages(Store, Id) ->
    case sql_stream_store:read_stream_forwards(Store, Id, 0, 1000, true) of
        {ok, #read_stream_page{status = stream_not_found}} ->
            [];
        {ok, #read_stream_page{messages = Messages, is_end = true}} ->
            Messages;
        {ok, #read_stream_page{messages = Messages, is_end = false, next_stream_version = Next}} ->
            Messages ++ messages_from(Store, Id, Next)
    end.

messages_from(Store, Id, From) ->
    case sql_stream_store:read_stream_forwards(Store, Id, From, 1000, true) of
        {ok, #read_stream_page{messages = Messages, is_end = true}} ->
            Messages;
        {ok, #read_stream_page{messages = Messages, is_end = false, next_stream_version = Next}} ->
            Messages ++ messages_from(Store, Id, Next)
    end.

types(Store, Id) ->
    [Message#stream_message.type || Message <- messages(Store, Id)].

body(#stream_message{json_data = Json}) when is_binary(Json) ->
    json:decode(Json).

count_type(Store, Id, Type) ->
    length([T || T <- types(Store, Id), T =:= Type]).
