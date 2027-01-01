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
    fold_forwards/6,
    first_forwards/4,
    page_size/1,
    latest_claim/2,
    latest_claim/3,
    read_forwards/3,
    append/5,
    append_with_id/6,
    append_many/4,
    append_any/4,
    message_id/0,
    encode/1,
    decode/1
]).

-define(PAGE, 256).
-define(PAGE_MAX, 10000).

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

%% Per-actor `page_size` wins over the application environment.
%% Missing both is 256. A bad value names the field and not the value.
-spec page_size(map()) -> {ok, pos_integer()} | {error, {bad_page_size, page_size}}.
page_size(Opts) when is_map(Opts) ->
    case maps:find(page_size, Opts) of
        {ok, Value} ->
            check_page(Value);
        error ->
            case application:get_env(sql_stream_store_actors, page_size) of
                undefined ->
                    {ok, ?PAGE};
                {ok, Value} ->
                    check_page(Value)
            end
    end.

check_page(N) when is_integer(N), N >= 1, N =< ?PAGE_MAX ->
    {ok, N};
check_page(_) ->
    {error, {bad_page_size, page_size}}.

%% Apply each page and drop it. The callback sees one page, never the
%% rest of the stream. `From` is a stream version.
-spec fold_forwards(
    sql_stream_store:store(),
    binary(),
    integer(),
    pos_integer(),
    fun(([ #stream_message{} ], term()) -> {ok, term()} | {halt, term()} | {error, term()}),
    term()
) ->
    {ok, term(), not_found | empty | {integer(), integer()}} | {error, term()}.
fold_forwards(Store, Id, From, Page, Fun, Acc)
    when is_integer(From), is_integer(Page), Page >= 1, is_function(Fun, 2) ->
    fold_pages(Store, Id, From, Page, Fun, Acc, undefined).

%% First message at or after `From`, without reading the rest.
-spec first_forwards(sql_stream_store:store(), binary(), integer(), pos_integer()) ->
    {ok, none | #stream_message{}} | {error, term()}.
first_forwards(Store, Id, From, Page) when is_integer(From), is_integer(Page), Page >= 1 ->
    case sql_stream_store:read_stream_forwards(Store, Id, From, Page, true) of
        {error, _} = Error ->
            Error;
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, none};
        {ok, #read_stream_page{messages = [Message | _]}} ->
            {ok, Message};
        {ok, #read_stream_page{messages = [], is_end = true}} ->
            {ok, none};
        {ok, #read_stream_page{messages = [], is_end = false, next_stream_version = Next}} ->
            first_forwards(Store, Id, Next, Page);
        {ok, Other} ->
            {error, {bad_page, Other}}
    end.

%% Kept through 1.3.0. A 1.2.5 or 1.2.0 runtime still calls this
%% after the new io is loaded and before the new runtime is loaded.
%% Removing it in 1.3.0 is an undef window: the old io has no
%% `fold_forwards/6`, so loading runtime first is also undef.
%% Drop this in the next minor, when 1.3.0 is the upgrade source.
-spec read_forwards(sql_stream_store:store(), binary(), integer()) ->
    {ok, [#stream_message{}], not_found | empty | {integer(), integer()}} | {error, term()}.
read_forwards(Store, Id, From) when is_integer(From) ->
    case fold_forwards(
        Store,
        Id,
        From,
        ?PAGE,
        fun(Ms, Acc) -> {ok, lists:reverse(Ms, Acc)} end,
        []
    ) of
        {ok, Rev, Tip} ->
            {ok, lists:reverse(Rev), Tip};
        {error, _} = Error ->
            Error
    end.

-spec latest_claim(sql_stream_store:store(), binary()) ->
    {ok, none | #stream_message{}} | {error, term()}.
latest_claim(Store, Id) ->
    latest_claim(Store, Id, ?PAGE).

-spec latest_claim(sql_stream_store:store(), binary(), pos_integer()) ->
    {ok, none | #stream_message{}} | {error, term()}.
latest_claim(Store, Id, Page) when is_integer(Page), Page >= 1 ->
    scan_claim(Store, Id, ?STREAM_VERSION_END, Page).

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

fold_pages(Store, Id, From, Page, Fun, Acc, Last) ->
    case sql_stream_store:read_stream_forwards(Store, Id, From, Page, true) of
        {error, shredded} = Error ->
            Error;
        {ok, #read_stream_page{status = stream_not_found}} ->
            {ok, Acc, not_found};
        {ok, #read_stream_page{messages = [], is_end = false}} ->
            {error, {empty_page, Id}};
        {ok, #read_stream_page{messages = Ms, is_end = false, next_stream_version = Next}} ->
            case Fun(Ms, Acc) of
                {ok, Acc1} ->
                    fold_pages(Store, Id, Next, Page, Fun, Acc1, last_message(Ms, Last));
                {halt, Acc1} ->
                    {ok, Acc1, tip(last_message(Ms, Last), undefined, undefined)};
                {error, _} = Error ->
                    Error
            end;
        {ok, #read_stream_page{
            messages = Ms,
            is_end = true,
            last_stream_version = LastVersion,
            last_stream_position = LastPosition
        }} ->
            case Fun(Ms, Acc) of
                {ok, Acc1} ->
                    {ok, Acc1, tip(last_message(Ms, Last), LastVersion, LastPosition)};
                {halt, Acc1} ->
                    {ok, Acc1, tip(last_message(Ms, Last), LastVersion, LastPosition)};
                {error, _} = Error ->
                    Error
            end;
        {ok, Other} ->
            {error, {bad_page, Other}};
        {error, _} = Error ->
            Error
    end.

last_message([], Last) ->
    Last;
last_message(Messages, _Last) ->
    lists:last(Messages).

tip(undefined, LastVersion, LastPosition) when is_integer(LastVersion), is_integer(LastPosition) ->
    {LastVersion, LastPosition};
tip(undefined, _, _) ->
    empty;
tip(#stream_message{stream_version = Version, position = Position}, _, _) ->
    {Version, Position}.

scan_claim(Store, Id, From, Page) ->
    case sql_stream_store:read_stream_backwards(Store, Id, From, Page, false) of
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
                    scan_claim(Store, Id, Next, Page)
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
