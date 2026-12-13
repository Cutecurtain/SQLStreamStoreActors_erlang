%%%-------------------------------------------------------------------
%% @doc The plain-handle list through the crypto wrapper, plus the
%% wrapper cases. Memory keys. The cursor is the ETS table.
%%
%% One `ensure_schema` at boot. The actor modules do not call it.
%% @end
%%%-------------------------------------------------------------------

-module(wrapper_actors_SUITE).

-include_lib("common_test/include/ct.hrl").
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    plain_list_through_wrapper/1,
    first_append_creates_one_key/1,
    empty_child_has_no_key/1,
    poison_creates_error_key/1,
    plain_handle_writes_no_key/1,
    shred_child_is_not_empty/1,
    shred_children_before_parent/1
]).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        plain_list_through_wrapper,
        first_append_creates_one_key,
        empty_child_has_no_key,
        poison_creates_error_key,
        plain_handle_writes_no_key,
        shred_child_is_not_empty,
        shred_children_before_parent
    ].

init_per_testcase(plain_handle_writes_no_key, Config) ->
    Config;
init_per_testcase(_Case, Config) ->
    [{world, actors_sqlite_world:wrapped()} | Config].

end_per_testcase(plain_handle_writes_no_key, _Config) ->
    ok;
end_per_testcase(_Case, Config) ->
    actors_ct:stop_store(?config(world, Config)),
    ok.

plain_list_through_wrapper(Config) ->
    lists:foreach(fun(Case) ->
        C = actors_SUITE:init_per_testcase(Case, Config),
        try apply(actors_SUITE, Case, [C]) of
            _ ->
                ok
        catch
            Class:Reason:Stack ->
                ct:fail({Case, Class, Reason, Stack})
        after
            actors_SUITE:end_per_testcase(Case, C)
        end
    end, actors_SUITE:all()).

first_append_creates_one_key(Config) ->
    World = world(Config),
    {ok, Sup} = actors_ct:start(World, <<"wrap-root">>, actors_edge),
    ok = sql_stream_store_actors:command(Sup, {add, 1}),
    {ok, [[Key, Alg, Wrapped]]} = select(World, <<"wrap-root">>),
    32 = byte_size(Key),
    <<"AES-256-GCM">> = Alg,
    false = Wrapped,
    1 = key_count(World).

empty_child_has_no_key(Config) ->
    World = world(Config),
    Store = maps:get(store, World),
    {ok, Sup} = actors_ct:start(World, <<"wrap-sup">>, actors_supervisor),
    %% The open event is on the parent. It does not create the child key.
    Version = sql_stream_store_actors:version(Sup),
    ok = append_open(Store, <<"wrap-sup">>, Version, <<"silent">>),
    {ok, []} = select(World, <<"silent">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"wrap-sup">>),
    {ok, _} = actors_ct:start(World, <<"wrap-sup">>, actors_supervisor),
    %% Claim is the child's first append. That creates the one key.
    {ok, [[Key, <<"AES-256-GCM">>, false]]} = select(World, <<"silent">>),
    32 = byte_size(Key).

poison_creates_error_key(Config) ->
    World = world(Config),
    Store = maps:get(store, World),
    poison(Store, <<"bad-wrap">>),
    {ok, Sup} = actors_ct:start(World, <<"wrap-q">>, actors_supervisor),
    {error, <<"fold_failed">>} = sql_stream_store_actors:open_child(Sup, <<"bad-wrap">>, actors_poison, #{}),
    {ok, [[ErrorKey, <<"AES-256-GCM">>, false]]} = select(World, <<"error:bad-wrap">>),
    {ok, [[ActorKey, <<"AES-256-GCM">>, false]]} = select(World, <<"bad-wrap">>),
    true = ErrorKey =/= ActorKey,
    32 = byte_size(ErrorKey),
    [Error] = actors_ct:messages(Store, <<"error:bad-wrap">>),
    Body = actors_ct:body(Error),
    <<"bad-wrap">> = maps:get(<<"id_original">>, Body),
    <<"fold_failed">> = maps:get(<<"kind">>, Body),
    false = maps:is_key(<<"json_data">>, Body),
    false = maps:is_key(<<"exception">>, Body).

plain_handle_writes_no_key(_Config) ->
    World = actors_sqlite_world:plain(),
    {ok, Keys} = sql_stream_store_crypto_keys_memory:start_link(),
    {ok, Sup} = actors_ct:start(World, <<"plain-root">>, actors_edge),
    ok = sql_stream_store_actors:command(Sup, {add, 1}),
    {keys, _, Tab} = Keys,
    {ok, []} = sql_stream_store_crypto_keys_memory:select(Tab, <<"plain-root">>),
    0 = sql_stream_store_crypto_keys_memory:count(Tab),
    actors_ct:kill(Sup),
    actors_ct:stop_store(World).

shred_child_is_not_empty(Config) ->
    World = world(Config),
    Store = maps:get(store, World),
    {ok, Sup} = actors_ct:start(World, <<"shred-sup">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Sup, <<"shred-me">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"shred-me">>, {add, 4}),
    ok = sql_stream_store_crypto:crypto_shred(Store, <<"shred-me">>),
    actors_ct:kill(Sup),
    actors_ct:wait_name(<<"shred-sup">>),
    {ok, Sup2} = actors_ct:start(World, <<"shred-sup">>, actors_supervisor),
    undefined = global:whereis_name(<<"shred-me">>),
    true = lists:member(<<"child_closed">>, actors_ct:types(Store, <<"shred-sup">>)),
    {error, shredded} = sql_stream_store:read_stream_backwards(Store, <<"shred-me">>, -1, 1, false),
    ok = sql_stream_store_crypto:crypto_shred(Store, <<"shred-me">>),
    true = is_process_alive(Sup2).

shred_children_before_parent(Config) ->
    World = world(Config),
    Store = maps:get(store, World),
    {ok, Root} = actors_ct:start(World, <<"shred-root">>, actors_supervisor),
    ok = sql_stream_store_actors:open_child(Root, <<"shred-mid">>, actors_supervisor, #{}),
    Mid = global:whereis_name(<<"shred-mid">>),
    ok = sql_stream_store_actors:open_child(Mid, <<"shred-edge">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"shred-edge">>, {add, 1}),
    ok = sql_stream_store_actors:open_child(Root, <<"shred-sib">>, actors_edge, #{}),
    ok = sql_stream_store_actors:command(<<"shred-sib">>, {add, 2}),
    actors_ct:kill(Root),
    actors_ct:wait_name(<<"shred-root">>),
    Boom = fun(S, Id) ->
        case Id of
            <<"shred-edge">> ->
                error(boom);
            _ ->
                sql_stream_store_crypto:crypto_shred(S, Id)
        end
    end,
    boom = try sql_stream_store_actors:shred_tree(Store, <<"shred-root">>, Boom) of
        Other ->
            {unexpected, Other}
    catch
        error:boom ->
            boom
    end,
    {ok, #read_stream_page{status = success}} =
        sql_stream_store:read_stream_forwards(Store, <<"shred-root">>, 0, 1, true),
    Parent = self(),
    ok = sql_stream_store_actors:shred_tree(Store, <<"shred-root">>, fun(S, Id) ->
        Parent ! {shred, Id},
        sql_stream_store_crypto:crypto_shred(S, Id)
    end),
    Order = shred_order(),
    <<"shred-root">> = lists:last(Order),
    true = pos(<<"shred-edge">>, Order) < pos(<<"shred-mid">>, Order),
    true = pos(<<"shred-mid">>, Order) < pos(<<"shred-root">>, Order),
    true = pos(<<"shred-sib">>, Order) < pos(<<"shred-root">>, Order),
    ok = sql_stream_store_actors:shred_tree(Store, <<"shred-root">>),
    {error, shredded} = sql_stream_store:read_stream_backwards(Store, <<"shred-root">>, -1, 1, false),
    {error, shredded} = sql_stream_store:read_stream_backwards(Store, <<"shred-edge">>, -1, 1, false).

world(Config) ->
    ?config(world, Config).

select(#{keys := {keys, sql_stream_store_crypto_keys_memory, Tab}}, Id) ->
    sql_stream_store_crypto_keys_memory:select(Tab, Id).

key_count(#{keys := {keys, sql_stream_store_crypto_keys_memory, Tab}}) ->
    sql_stream_store_crypto_keys_memory:count(Tab).

shred_order() ->
    shred_order([]).

shred_order(Acc) ->
    receive
        {shred, Id} ->
            shred_order(Acc ++ [Id])
    after 0 ->
        Acc
    end.

pos(Id, Order) ->
    pos(Id, Order, 0).

pos(Id, [Id | _], N) ->
    N;
pos(Id, [_ | Rest], N) ->
    pos(Id, Rest, N + 1).

poison(Store, Id) ->
    {ok, _} = sql_stream_store_actors_io:append_any(Store, Id, <<"state">>, #{<<"poison">> => true}),
    ok.

append_open(Store, SupId, Expected, ChildId) ->
    case sql_stream_store_actors_io:append(Store, SupId, Expected, <<"child_opened">>, #{
        <<"id_original">> => ChildId,
        <<"module">> => <<"actors_edge">>,
        <<"args">> => #{}
    }) of
        {ok, _} ->
            ok;
        {error, _} = Error ->
            Error
    end.
