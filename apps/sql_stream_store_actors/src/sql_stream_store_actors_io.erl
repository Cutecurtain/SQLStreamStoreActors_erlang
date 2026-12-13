%%%-------------------------------------------------------------------
%% @doc Store reads and appends. Calls `sql_stream_store:*` only.
%%
%% The tail read is `read_stream_backwards` from version -1, count 1,
%% prefetch false. The type is on the message. This module does not
%% branch on a plain or wrapped handle.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_actors_io).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    tail/2,
    read_forwards/3,
    latest_claim/2,
    append/5,
    append_with_id/6,
    append_many/4,
    append_any/4,
    message_id/0,
    encode/1,
    decode/1
]).

-define(PAGE, 256).

-spec tail(sql_stream_store:store(), binary()) ->
    {ok, not_found | empty | {version_only, integer()} | {message, #stream_message{}}} | {error, term()}.
tail(Store, Id) ->
    case sql_stream_store:read_stream_backwards(Store, Id, ?STREAM_VERSION_END, 1, false) of
        {error, shredded} = Error ->
            Error;
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, not_found};
        {ok, #read_stream_page{status = success, messages = []}} ->
            %% A deleted last message leaves the stream version in place
            %% and an empty page. That is not an empty stream.
            case sql_stream_store:read_stream_head_version(Store, Id) of
                {ok, Version} when is_integer(Version), Version >= 0 ->
                    {ok, {version_only, Version}};
                _ ->
                    {ok, empty}
            end;
        {ok, #read_stream_page{status = success, messages = [Message]}} ->
            {ok, {message, Message}};
        {ok, Other} ->
            {error, {bad_page, Other}};
        {error, _} = Error ->
            Error
    end.

-spec read_forwards(sql_stream_store:store(), binary(), integer()) ->
    {ok, [#stream_message{}], not_found | empty | {integer(), integer()}} | {error, term()}.
read_forwards(Store, Id, From) when is_integer(From) ->
    collect(Store, Id, From, []).

-spec latest_claim(sql_stream_store:store(), binary()) ->
    {ok, none | #stream_message{}} | {error, term()}.
latest_claim(Store, Id) ->
    scan_claim(Store, Id, ?STREAM_VERSION_END).

-spec append(sql_stream_store:store(), binary(), integer(), binary(), term()) ->
    {ok, #append_result{}} | {error, term()}.
append(Store, Id, Expected, Type, Body) when is_binary(Type) ->
    append_many(Store, Id, Expected, [{Type, Body}]).

-spec append_with_id(sql_stream_store:store(), binary(), integer(), binary(), term(), binary()) ->
    {ok, #append_result{}} | {error, term()}.
append_with_id(Store, Id, Expected, Type, Body, MessageId)
    when is_binary(Type), is_binary(MessageId) ->
    Message = #new_stream_message{
        message_id = MessageId,
        type = Type,
        json_data = encode(Body),
        json_metadata = <<"{}">>
    },
    sql_stream_store:append_to_stream(Store, Id, Expected, [Message]).

-spec append_many(sql_stream_store:store(), binary(), integer(), [{binary(), term()}]) ->
    {ok, #append_result{}} | {error, term()}.
append_many(Store, Id, Expected, Typed) when is_list(Typed) ->
    Messages = [message(Type, Body) || {Type, Body} <- Typed],
    sql_stream_store:append_to_stream(Store, Id, Expected, Messages).

%% Error-stream append. Does not read that stream. Recovery does not
%% read it to decide who runs, and neither does this write.
-spec append_any(sql_stream_store:store(), binary(), binary(), term()) ->
    {ok, #append_result{}} | {error, term()}.
append_any(Store, Id, Type, Body) ->
    append(Store, Id, ?EXPECTED_VERSION_ANY, Type, Body).

-spec message_id() -> binary().
message_id() ->
    T = erlang:system_time(nanosecond),
    N = erlang:unique_integer([positive]) band 16#FFFFFFFF,
    P = erlang:phash2({node(), self()}),
    <<A:32, B:16, C:16, D:16, E:48>> = <<T:64, N:32, P:32>>,
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

-spec encode(term()) -> binary().
encode(Term) ->
    iolist_to_binary(json:encode(Term)).

-spec decode(binary()) -> term().
decode(Bin) when is_binary(Bin) ->
    json:decode(Bin).

collect(Store, Id, From, Acc) ->
    case sql_stream_store:read_stream_forwards(Store, Id, From, ?PAGE, true) of
        {error, shredded} = Error ->
            Error;
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, lists:reverse(Acc), not_found};
        {ok, #read_stream_page{messages = [], is_end = false}} ->
            {error, {empty_page, Id}};
        {ok, #read_stream_page{messages = Ms, is_end = false, next_stream_version = Next}} ->
            collect(Store, Id, Next, lists:reverse(Ms, Acc));
        {ok, #read_stream_page{
            messages = Ms,
            is_end = true,
            last_stream_version = LastVersion,
            last_stream_position = LastPosition
        }} ->
            All = lists:reverse(lists:reverse(Ms, Acc)),
            {ok, All, tip(All, LastVersion, LastPosition)};
        {ok, Other} ->
            {error, {bad_page, Other}};
        {error, _} = Error ->
            Error
    end.

tip([], LastVersion, LastPosition) when is_integer(LastVersion), is_integer(LastPosition) ->
    {LastVersion, LastPosition};
tip([], _, _) ->
    empty;
tip(Messages, _, _) ->
    Last = lists:last(Messages),
    {Last#stream_message.stream_version, Last#stream_message.position}.

scan_claim(Store, Id, From) ->
    case sql_stream_store:read_stream_backwards(Store, Id, From, ?PAGE, false) of
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, none};
        {ok, #read_stream_page{messages = [], is_end = true}} ->
            {ok, none};
        {ok, #read_stream_page{messages = [], is_end = false}} ->
            {error, {empty_page, Id}};
        {ok, #read_stream_page{messages = Ms, is_end = End, next_stream_version = Next}} ->
            case first_claim(Ms) of
                {ok, Message} ->
                    {ok, Message};
                none when End ->
                    {ok, none};
                none ->
                    scan_claim(Store, Id, Next)
            end;
        {error, shredded} = Error ->
            Error;
        {error, _} = Error ->
            Error;
        {ok, Other} ->
            {error, {bad_page, Other}}
    end.

first_claim([]) ->
    none;
first_claim([#stream_message{type = Type} = Message | Rest]) ->
    case claim_type(Type) of
        true ->
            {ok, Message};
        false ->
            first_claim(Rest)
    end.

claim_type(<<"claimed">>) ->
    true;
claim_type(<<"renewed">>) ->
    true;
claim_type(<<"taken_over">>) ->
    true;
claim_type(_) ->
    false.

message(Type, Body) ->
    #new_stream_message{
        message_id = message_id(),
        type = Type,
        json_data = encode(Body),
        json_metadata = <<"{}">>
    }.
