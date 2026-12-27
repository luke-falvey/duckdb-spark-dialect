-- sentences() splits text like the JDK's BreakIterator (src/spark_break_rules.inc)

SELECT s, sentences(s) FROM VALUES ('Hi there. bye now. Ok'), ('a. B'), ('a! b'), ('a?) b'), ('a. (B'), ('yyyy-MM-dd'), ('a--b, 1-2'), ('don\u0027t \u0027a\u0027') AS t(s);

SELECT s, sentences(s) FROM VALUES ('$5.00 5% #1 a_b'), ('http://x.y/z?q=1&r=2 a@b.com'), ('日本語カタカナひらがな漢字かな1日'), ('한글 테스트。다음'), ('! ? !'), ('  a  '), ('é.à x² ½'), ('Mr. Smith went to 1.5 St. etc.), and') AS t(s);

SELECT s, sentences(s) FROM VALUES ('"Hi." He'), ('a।क'), ('a. – B'), ('L.CC. ('), ('a. (('), ('2024-01-15T10:20:30.5'), ('é𝄞 𝒜b'), ('𝄞') AS t(s);

SELECT s, sentences(s) FROM VALUES ('🙂 a🙂b'), (' 。"-ábA?́'), ('1b)b ))&.\u0027"'), ('!b,カ%$.?。%A'), ('́1 a..b'), (' "B& \u0027a\u0027  ́a?"Bb'), ('  .!'), (' ?(-1.。(。') AS t(s);

SELECT s, sentences(s) FROM VALUES ('1\u0027A&)b1 A?.\u0027 b'), ('A Bb́a'), ('\u0027%$b。日?あカ'), ('A.Bb'), ('  .&! $,Ab  "カ)'), ('/B.-/)\u0027(a..b%b'), ('a.カ(.。"'), ('カ\u0027!.') AS t(s);

SELECT s, sentences(s) FROM VALUES ('(b)。 .,.。A'), ('-?)$a'), ('-.Ab?-'), ('./!B あAA!あ!'), ('$",, A. .B &A$'), (' &1?...!'), (' 1-?'), ('B...') AS t(s);

SELECT s, sentences(s) FROM VALUES ('!́?'), ('日aAb(b.",.$b" $'), ('\u0027.\u0027!'), ('? ,BAA  ?&a/A'), (' ab/B,A../.日$'), ('.。"あ1-.Aaあ,B日'), ('&.日 .A %?。'), ('AAAbb-́') AS t(s);

SELECT s, sentences(s) FROM VALUES ('.日?)日B % '), ('"?́bb%́!B..$日'), ('bb,Aaカ%!$a日1?(́'), (',bAAb'), ('b"b..。 日b--)'), ('あB。'), ('A ?。カ(Ab.$'), ('́(..。') AS t(s);

SELECT s, sentences(s) FROM VALUES ('B-,A"́%"'), ('%b  a..  '), (' AA'), (' ,)?./&.A'), ('Aá$-'), ('. ́'), ('"́あA1!A'), ('&AA1日-( Abb(b1A"') AS t(s);

SELECT s, sentences(s) FROM VALUES ('..-,b A'), ('/ .a .A'), ('あ,%a A\u0027/あカ'), ('a-.。 .'), (')B"%?.%B'), ('b..!,. '), ('.&(b.'), (' .bA.1)日') AS t(s);

SELECT s, sentences(s) FROM VALUES ('Aカカ  ,.'), ('$./ b !.'), ('-!\u0027日  Bあ ?b'), (' .)B&カa'), ('\u0027a b,bb。-!A'), ('あ(.- あ.カ.b日'), ('bA..??.́!.)( '), ('. \u0027baカb?/)。áb') AS t(s);

SELECT s, sentences(s) FROM VALUES ('bA 日-)日日́.?日カ,'), ('/あ.A.!あ.$bカb'), ('b1%)\u0027!??カa'), ('カ.b))?。,\u0027)'), (' /$    '), ('。A&A?/。(-'), ('Bb"A \u0027,bÁ"$́&.'), ('?,?a A $bab') AS t(s);

SELECT s, sentences(s) FROM VALUES ('́) !カ%。'), (')A\u0027B&(B-!A".'), ('。.!.(。,b((.A/a'), (',カ\u0027a$.)A'), ('.。 )́B&? aAa.'), ('. あ'), ('あ! %b%?,?%日1A-。'), ('.,。/(.1 ?(́B') AS t(s);

SELECT s, sentences(s) FROM VALUES ('&-B. a.'), ('!" (AA日b $ .。b'), ('.%('), (').\u0027  -́A,1'), ('! !/b'), ('/\u0027b。b.%A%カAb日.( '), ('1.́!'), ('A. B́-b/../A$B。') AS t(s);

SELECT s, sentences(s) FROM VALUES ('.% ,日.A\u0027.'), ('?Aカ.&B.).-. '), ('A.カB.́.B日'), ('&\u0027b.b!'), ('..  b& \u0027'), ('! ああA b'), ('b日  ́-'), ('.!.b́ ,$".&..)カ') AS t(s);

SELECT s, sentences(s) FROM VALUES ('b"aB'), ('%b$A$.あ,b.。&bb$-'), (' 。.a日あ?a'), (',)あ$'), ('bBA A,b&(b日a!'), ('.ba.,́?́1\u0027.).A'), ('%/a&.)& b?B%'), (' 日 ?Bカ?Ba?/') AS t(s);

SELECT s, sentences(s) FROM VALUES ('b&b!B\u0027b)'), (',)!&'), (' .́! .a%A.あ́'), (' . ?.,́ -あ"A( '), ('b.%(!/ B),'), ('bB !&%b,?%A.1aカ日'), ('(?1!    ..あ"'), ('A A (A.1!)(BA$(') AS t(s);

SELECT s, sentences(s) FROM VALUES ('。Aab '), ('( &. '), ('.ab, ́b11&('), (',あ!Aあa! ?b &'), (' 日\u0027 b. ́b'), ('.AA$́。(.-A。,'), ('A)́'), ('B。?(AAa ') AS t(s);

SELECT s, sentences(s) FROM VALUES ('1 &bAA'), ('"&b.A$'), (')́ A'), (' AbAAb?カbb-1!'), (')  b B́ \u0027A'), ('&あ,́1$,bAA %'), ('。ab!\u0027。A-'), ('/%$.,Ab ') AS t(s);

SELECT s, sentences(s) FROM VALUES ('/ 1日. ́́!? (1'), ('あ\u0027日.B &A.'), ('!Abb/!&A& bあ '), (',? カ bbA.)&,あb'), ('b.11b)(カbA'), ('?1 B..$\u0027.。あ&1"'), ('aあ1b $-A/.カ.\u0027(あ'), ('.b。&-\u0027') AS t(s);

SELECT s, sentences(s) FROM VALUES ('b bA1\u0027".'), ('日 ? .A,&'), ('!.b/'), ('b\u0027&".'), ('?́b'), ('.AA-A&。'), ('-&.あa%, &  B'), ('-(Áb).あ。A!..bbb') AS t(s);

SELECT s, sentences(s) FROM VALUES ('$.A  .?a'), ('A。)(。a\u0027.b?&'), ('- ́́ b,&\u0027b?日)'), ('-A,$&.。日.'), (' カ"b..B'), ('b.) ('), ('。1A日(($1́?1!$%,a') AS t(s);

SELECT sentences(''), sentences(NULL), sentences('a. B', 'en', 'US'), sentences('a\n\nB.\r\nC\u2029d');
