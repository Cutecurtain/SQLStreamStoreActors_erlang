%%%-------------------------------------------------------------------
%% @doc In-memory store behind HAL. The actor store handle is the HTTP
%% client of that listener. The cursor is the ETS table.
%%
%% No Docker, no SQL, no dialect, no crypto. Remote calls only for
%% `sql_stream_store_hal`, `sql_stream_store_http_store`, and
%% `sql_stream_store_in_memory_store`, so this file compiles against
%% `sql_stream_store_common`. Do not `-include` those apps' headers.
%%
%% The sibling prefix stripper is not copied. The HTTP client talks
%% to HAL on port 0 at `http://127.0.0.1:{port}/`.
%%
%% Stop the listener before disposing the in-memory store. `stop/1`
%% does not dispose the store.
%% @end
%%%-------------------------------------------------------------------

-module(actors_hal_world).

-export([start/0]).

start() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_in_memory),
    {ok, _} = application:ensure_all_started(sql_stream_store_hal),
    {ok, _} = application:ensure_all_started(sql_stream_store_http),
    {ok, _} = application:ensure_all_started(sql_stream_store_actors),
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{
        get_utc_now => fun() -> erlang:system_time(microsecond) end
    }),
    Inner = sql_stream_store:store(sql_stream_store_in_memory_store, Pid),
    {ok, Listener} = sql_stream_store_hal:start_link(Inner, #{}),
    Port = sql_stream_store_hal:port(Listener),
    {ok, Client} = sql_stream_store_http_store:start_link(#{
        base_address => base_address(Port),
        get_utc_now => fun() -> erlang:system_time(microsecond) end,
        log_name => <<"actors_hal">>
    }),
    Store = sql_stream_store:store(sql_stream_store_http_store, Client),
    {ok, Cursor} = sql_stream_store_actors_cursor_memory:start_link(),
    ok = sql_stream_store_actors_cursor:ensure_schema(Cursor),
    #{
        store => Store,
        cursor => Cursor,
        pid => Pid,
        listener => Listener,
        stop => fun stop/1
    }.

%% The HTTP client first, then the listener, then the store. A traced
%% world is not what `end_per_testcase` stops. This map still holds the
%% client.
stop(#{store := Store, listener := Listener, pid := Pid}) ->
    dispose(Store),
    stop_listener(Listener),
    dispose_inner(Pid),
    ok.

base_address(Port) when is_integer(Port) ->
    iolist_to_binary([
        <<"http://127.0.0.1:">>,
        integer_to_binary(Port),
        <<"/">>
    ]).

dispose(Store) ->
    try sql_stream_store:dispose(Store) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

stop_listener(Pid) when is_pid(Pid) ->
    try sql_stream_store_hal:stop(Pid) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.

dispose_inner(Pid) ->
    try sql_stream_store_in_memory_store:dispose(Pid) of
        _ ->
            ok
    catch
        _:_ ->
            ok
    end.
