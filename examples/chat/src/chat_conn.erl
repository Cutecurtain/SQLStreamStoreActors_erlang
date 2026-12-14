%%%-------------------------------------------------------------------
%% @doc One TCP client. Terms, not lines. `{packet, 4}`.
%%
%% The first term is `{join, Name}`. After that the hub owns presence.
%% This process only forwards.
%% @end
%%%-------------------------------------------------------------------

-module(chat_conn).

-export([accept/2]).

accept(Listen, Hub) ->
    case gen_tcp:accept(Listen) of
        {ok, Sock} ->
            Pid = spawn(fun() -> wait(Sock, Hub) end),
            ok = gen_tcp:controlling_process(Sock, Pid),
            Pid ! go,
            accept(Listen, Hub);
        {error, closed} ->
            ok;
        {error, _} ->
            ok
    end.

wait(Sock, Hub) ->
    receive
        go ->
            inet:setopts(Sock, [{active, once}, {nodelay, true}]),
            loop(Sock, Hub, undefined)
    after 5000 ->
        gen_tcp:close(Sock)
    end.

loop(Sock, Hub, Name) ->
    receive
        {tcp, Sock, Bin} ->
            inet:setopts(Sock, [{active, once}]),
            case decode(Bin) of
                {ok, Term} ->
                    case handle(Term, Sock, Hub, Name) of
                        stop ->
                            ok;
                        Name1 ->
                            loop(Sock, Hub, Name1)
                    end;
                error ->
                    goodbye(Sock, Hub, Name)
            end;
        {tcp_closed, Sock} ->
            left(Hub, Name);
        {tcp_error, Sock, _} ->
            left(Hub, Name);
        {send, Term} ->
            case gen_tcp:send(Sock, term_to_binary(Term)) of
                ok ->
                    loop(Sock, Hub, Name);
                {error, _} ->
                    left(Hub, Name)
            end
    after timeout(Name) ->
        goodbye(Sock, Hub, Name)
    end.

timeout(undefined) ->
    30000;
timeout(_) ->
    infinity.

handle({join, Name}, Sock, Hub, undefined) ->
    case chat_hub:join(Hub, Name) of
        {ok, Welcome} ->
            send(Sock, Welcome),
            Name;
        {error, Reason} ->
            send(Sock, {error, Reason}),
            gen_tcp:close(Sock),
            stop
    end;
handle({say, Text}, Sock, Hub, Name) when Name =/= undefined ->
    case chat_hub:say(Hub, Text) of
        ok ->
            Name;
        {error, Reason} ->
            send(Sock, {error, Reason}),
            Name
    end;
handle(typing, _Sock, Hub, Name) when Name =/= undefined ->
    chat_hub:typing(Hub),
    Name;
handle(idle, _Sock, Hub, Name) when Name =/= undefined ->
    chat_hub:idle(Hub),
    Name;
handle(quit, Sock, Hub, Name) ->
    goodbye(Sock, Hub, Name),
    stop;
handle(_Other, Sock, _Hub, Name) ->
    send(Sock, {error, bad_request}),
    Name.

goodbye(Sock, Hub, Name) ->
    left(Hub, Name),
    gen_tcp:close(Sock),
    stop.

left(_Hub, undefined) ->
    ok;
left(Hub, _Name) ->
    chat_hub:leave(Hub).

send(Sock, Term) ->
    _ = gen_tcp:send(Sock, term_to_binary(Term)),
    ok.

decode(Bin) ->
    try binary_to_term(Bin, [safe]) of
        Term ->
            {ok, Term}
    catch
        _:_ ->
            error
    end.
