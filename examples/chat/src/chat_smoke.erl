%%%-------------------------------------------------------------------
%% @doc Scripted clients. No terminal.
%%
%% Says a line, sends typing, kills the room actor, and checks the history.
%% Join, leave, typing, idle, and said are on the room stream. Then starts
%% a new hub on the same store. The new process was not given the history.
%% It reads it from the stream. <<"child_opened">> is on the parent stream.
%% The chat facts are on the child.
%% @end
%%%-------------------------------------------------------------------

-module(chat_smoke).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([run/2]).

run(Dialect, Mode) ->
    io:format("~s ~s~n", [Dialect, Mode]),
    case chat_store:start(Dialect, Mode) of
        {ok, World} ->
            try
                check(World),
                ok
            after
                chat_store:stop(World)
            end;
        {error, Reason} ->
            {error, Reason}
    end.

check(#{store := Store, cursor := Cursor}) ->
    {ok, Hub} = chat_hub:start_link(Store, Cursor, #{
        port => 0,
        id => <<"smoke">>,
        quiet => true
    }),
    try
        Port = chat_hub:port(Hub),
        Token = integer_to_binary(erlang:unique_integer([positive])),
        Text = <<"smoke ", Token/binary>>,
        {ok, Alice} = join(Port, <<"alice">>),
        {ok, Bob, _BobHistory, [<<"alice">>], []} = join_full(Port, <<"bob">>),
        {joined, <<"bob">>} = recv(Alice),
        ok = send(Alice, {say, Text}),
        {said, <<"alice">>, Text} = recv(Alice),
        {said, <<"alice">>, Text} = recv(Bob),
        ok = send(Alice, typing),
        {typing, <<"alice">>} = recv(Bob),
        timeout = recv(Alice, 300),
        {ok, History, Version} = chat_hub:crash(Hub),
        true = lists:member({said, <<"alice">>, Text}, History),
        true = lists:member({joined, <<"alice">>}, History),
        true = lists:member({joined, <<"bob">>}, History),
        true = lists:member({typing, <<"alice">>}, History),
        true = lists:member({idle, <<"alice">>}, History),
        true = Version > length(History),
        {rebuilt, Wire} = recv(Alice),
        {rebuilt, Wire} = recv(Bob),
        true = lists:member({msg, <<"alice">>, Text}, Wire),
        true = lists:member({typing, <<"alice">>}, Wire),
        true = lists:member({idle, <<"alice">>}, Wire),
        false = lists:any(fun
            ({msg, _, <<"typing">>}) -> true;
            (_) -> false
        end, Wire),
        io:format("history ~b event(s), stream version ~b~n", [length(History), Version]),
        ok = chat_hub:stop(Hub),
        {ok, Hub2} = chat_hub:start_link(Store, Cursor, #{
            port => 0,
            id => <<"smoke">>,
            quiet => true
        }),
        try
            Port2 = chat_hub:port(Hub2),
            {ok, _Alice2, Again, _Present, _Typing} = join_full(Port2, <<"alice">>),
            true = lists:member({msg, <<"alice">>, Text}, Again),
            true = lists:member({joined, <<"alice">>}, Again),
            true = lists:member({typing, <<"alice">>}, Again),
            true = lists:member({idle, <<"alice">>}, Again),
            io:format("new process read the same line~n")
        after
            chat_hub:stop(Hub2)
        end
    after
        ignore_stop(Hub)
    end,
    %% Membership only. claimed and taken_over are also on these streams.
    Parent = types(messages(Store, <<"smoke">>)),
    Child = types(messages(Store, <<"smoke/room">>)),
    true = lists:member(<<"child_opened">>, Parent),
    false = lists:member(<<"said">>, Parent),
    false = lists:member(<<"joined">>, Parent),
    false = lists:member(<<"left">>, Parent),
    false = lists:member(<<"typing">>, Parent),
    false = lists:member(<<"idle">>, Parent),
    true = lists:member(<<"said">>, Child),
    true = lists:member(<<"joined">>, Child),
    true = lists:member(<<"left">>, Child),
    true = lists:member(<<"typing">>, Child),
    true = lists:member(<<"idle">>, Child),
    false = lists:member(<<"child_opened">>, Child),
    ok.

types(Messages) ->
    [Message#stream_message.type || Message <- Messages].

messages(Store, Id) ->
    case sql_stream_store:read_stream_forwards(Store, Id, 0, 1000, true) of
        {ok, #read_stream_page{status = stream_not_found}} ->
            [];
        {ok, #read_stream_page{messages = Messages, is_end = true}} ->
            Messages;
        Other ->
            error({read, Id, Other})
    end.

ignore_stop(Pid) ->
    try chat_hub:stop(Pid) of
        _ -> ok
    catch
        _:_ -> ok
    end.

join(Port, Name) ->
    {ok, Sock, _History, _Present, _Typing} = join_full(Port, Name),
    {ok, Sock}.

join_full(Port, Name) ->
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [
        binary, {packet, 4}, {active, false}, {nodelay, true}
    ], 5000),
    ok = gen_tcp:send(Sock, term_to_binary({join, Name})),
    case recv(Sock) of
        {welcome, History, Present, Typing} ->
            {ok, Sock, History, Present, Typing};
        Other ->
            error({join, Other})
    end.

send(Sock, Term) ->
    gen_tcp:send(Sock, term_to_binary(Term)).

recv(Sock) ->
    recv(Sock, 10000).

recv(Sock, Timeout) ->
    case gen_tcp:recv(Sock, 0, Timeout) of
        {ok, Bin} ->
            binary_to_term(Bin, [safe]);
        {error, timeout} ->
            timeout;
        {error, Reason} ->
            error({recv, Reason})
    end.
