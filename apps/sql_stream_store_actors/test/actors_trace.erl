%%%-------------------------------------------------------------------
%% @doc Store double. Records calls and can return `{error, shredded}`
%% without the crypto application.
%% @end
%%%-------------------------------------------------------------------

-module(actors_trace).

-behaviour(sql_stream_store).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    start/1,
    calls/1,
    shred/2,
    append_on_forward/2,
    append_to_stream/4,
    delete_stream/3,
    delete_message/3,
    set_stream_metadata/6,
    read_stream_forwards/5,
    read_stream_backwards/5,
    read_all_forwards/4,
    read_all_backwards/4,
    read_head_position/1,
    read_stream_head_position/2,
    read_stream_head_version/2,
    get_stream_metadata/2,
    list_streams/3,
    list_streams/4,
    subscribe_to_stream/7,
    subscribe_to_all/6,
    dispose/1
]).

start(Inner) ->
    Tab = ets:new(?MODULE, [public, set]),
    ets:insert(Tab, [{inner, Inner}, {seq, 0}, {shredded, #{}}]),
    {ok, sql_stream_store:store(?MODULE, Tab)}.

%% The next forward read of `Id` appends one event first. Used to
%% show that a write during replay fails the claim.
append_on_forward({store, ?MODULE, Tab}, Id) when is_binary(Id) ->
    ets:insert(Tab, {append_on_forward, Id}),
    ok.

calls({store, ?MODULE, Tab}) ->
    Listed = lists:sort([Item || {{call, _}, _} = Item <- ets:tab2list(Tab)]),
    [Call || {_, Call} <- Listed].

shred({store, ?MODULE, Tab}, Id) when is_binary(Id) ->
    [{shredded, Map}] = ets:lookup(Tab, shredded),
    ets:insert(Tab, {shredded, Map#{Id => true}}),
    ok.

append_to_stream(Tab, StreamId, Expected, Messages) ->
    log(Tab, {append_to_stream, StreamId, Expected}),
    forward(append_to_stream, Tab, [StreamId, Expected, Messages]).

delete_stream(Tab, StreamId, Expected) ->
    forward(delete_stream, Tab, [StreamId, Expected]).

delete_message(Tab, StreamId, MessageId) ->
    forward(delete_message, Tab, [StreamId, MessageId]).

set_stream_metadata(Tab, StreamId, Expected, MaxAge, MaxCount, Metadata) ->
    forward(set_stream_metadata, Tab, [StreamId, Expected, MaxAge, MaxCount, Metadata]).

read_stream_forwards(Tab, StreamId, From, Count, Prefetch) ->
    log(Tab, {read_stream_forwards, StreamId, From, Count, Prefetch}),
    maybe_append_on_forward(Tab, StreamId),
    shredded_or(Tab, StreamId, fun() ->
        forward(read_stream_forwards, Tab, [StreamId, From, Count, Prefetch])
    end).

maybe_append_on_forward(Tab, StreamId) ->
    case ets:lookup(Tab, append_on_forward) of
        [{append_on_forward, StreamId}] ->
            ets:delete(Tab, append_on_forward),
            [{inner, Inner}] = ets:lookup(Tab, inner),
            Message = #new_stream_message{
                message_id = sql_stream_store_actors_io:message_id(),
                type = <<"n">>,
                json_data = <<"{\"n\":0}">>,
                json_metadata = <<"{}">>
            },
            {ok, _} = sql_stream_store:append_to_stream(
                Inner, StreamId, ?EXPECTED_VERSION_ANY, [Message]
            ),
            ok;
        _ ->
            ok
    end.

read_stream_backwards(Tab, StreamId, From, Count, Prefetch) ->
    log(Tab, {read_stream_backwards, StreamId, From, Count, Prefetch}),
    shredded_or(Tab, StreamId, fun() ->
        forward(read_stream_backwards, Tab, [StreamId, From, Count, Prefetch])
    end).

read_all_forwards(Tab, From, Count, Prefetch) ->
    forward(read_all_forwards, Tab, [From, Count, Prefetch]).

read_all_backwards(Tab, From, Count, Prefetch) ->
    forward(read_all_backwards, Tab, [From, Count, Prefetch]).

read_head_position(Tab) ->
    forward(read_head_position, Tab, []).

read_stream_head_position(Tab, StreamId) ->
    forward(read_stream_head_position, Tab, [StreamId]).

read_stream_head_version(Tab, StreamId) ->
    forward(read_stream_head_version, Tab, [StreamId]).

get_stream_metadata(Tab, StreamId) ->
    forward(get_stream_metadata, Tab, [StreamId]).

list_streams(Tab, Max, Token) ->
    forward(list_streams, Tab, [Max, Token]).

list_streams(Tab, Pattern, Max, Token) ->
    forward(list_streams, Tab, [Pattern, Max, Token]).

subscribe_to_stream(Tab, StreamId, Version, Received, Dropped, CaughtUp, Prefetch) ->
    forward(subscribe_to_stream, Tab, [StreamId, Version, Received, Dropped, CaughtUp, Prefetch]).

subscribe_to_all(Tab, Position, Received, Dropped, CaughtUp, Prefetch) ->
    forward(subscribe_to_all, Tab, [Position, Received, Dropped, CaughtUp, Prefetch]).

dispose(Tab) ->
    forward(dispose, Tab, []).

shredded_or(Tab, StreamId, Fun) ->
    [{shredded, Map}] = ets:lookup(Tab, shredded),
    case maps:get(StreamId, Map, false) of
        true ->
            {error, shredded};
        false ->
            Fun()
    end.

log(Tab, Call) ->
    N = ets:update_counter(Tab, seq, 1),
    ets:insert(Tab, {{call, N}, Call}).

forward(Fun, Tab, Args) ->
    [{inner, {store, Mod, Inner}}] = ets:lookup(Tab, inner),
    apply(Mod, Fun, [Inner | Args]).
