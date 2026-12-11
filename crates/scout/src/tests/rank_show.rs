//! Go: `internal/scout/rank_show_test.go` (66 lines).

use crate::rank::{rank_streams, title_overlap, title_tokens, RankFilters, RawStream};

use super::rank::{rs, titles};

// Créature S1E1 as the indexers answered it on 2026-10-11, and the Horizons release Den Web auto-played.
// Every name here is from that list; the only thing invented is which ones are cached.
#[test]
fn rank_streams_a_spin_off_or_another_episode_sinks_below_the_show() {
    let cached = |s: &mut RawStream| {
        s.cached = true;
        s.cache_known = true;
    };
    let streams = [
        rs("Creature.Horizons.The.Series.S01E01.The.Pendant.That.Starts.It.All.Part.One.1080p.NF.WEB-DL.AAC2.0.H.264-VARYG.mkv", cached),
        rs("Creature.Master.Journeys.The.Series.S01E01.to.Train.or.Not.to.Train!.1080p.NF.WEB-DL.DDP2.0.x264-NanDesuKa.mkv", cached),
        rs("www.site.org - Creature S00E82 Distant Blue Sky 1080p AMZN WEB-DL DDP2 0 H 264-Kitsune", cached),
        rs("Créature Horizons - 01 (1920x1080 - Cartoon Network CA).mkv", cached),
        rs("Créature (1997) - S01E01 - Créature - I Choose You! (1080p BluRay x265 ImE).mkv", |_| {}),
        rs("Creature - Temporada 1 - 001.mp4", |_| {}),
    ];
    let ranked = rank_streams(
        &streams,
        RankFilters {
            result_cap: 10,
            show_tokens: title_tokens("Créature"),
            episode: Some([1, 1]),
            ..Default::default()
        },
    );
    let got = titles(&ranked);
    assert_eq!(
        got[0], streams[4].title,
        "the 1997 show's own S01E01 must lead, uncached or not; got {got:?}"
    );
    assert_eq!(
        got[1], streams[5].title,
        "a season word and number between show and episode name neither; got {got:?}"
    );
}

// A 1990–2000 series' S1E1 auto-played its 2019 reboot's S01E01: the reboot shares every word of the show's name and
// its releases are better encoded. The names follow a real list of that shape; which ones are cached is invented. A
// release naming its show with a year outside the series' run sinks, with an episode marker or without one; one
// naming no year, a year inside the run, or a year only in its group tag is judged as before.
#[test]
fn rank_streams_a_reboot_named_for_another_year_sinks_below_the_show() {
    let cached = |s: &mut RawStream| {
        s.cached = true;
        s.cache_known = true;
    };
    let streams = [
        rs("The Show 2019 S01E01 720p HDTV x264-GRPA", cached),
        rs("The.Show.2019.S01E01.Part.One.The.Pilot.1080p.WEB-DL.DDP2.0.H.264-GRPB.mkv", cached),
        rs("the.show.2019.part.1.the.pilot.720p.hdtv.x264-grpa.mkv", |_| {}),
        rs("The Show (1991) - S01E01 - The Tale of the Pilot (480p DVD x265 GRPC).mkv", |_| {}),
        rs("The Show - S01E01 - The Tale of the Pilot (480p x265 GRPD2020).mkv", |_| {}),
    ];
    let filters = |show_run| RankFilters {
        result_cap: 10,
        show_tokens: title_tokens("The Show?"),
        episode: Some([1, 1]),
        show_run,
        ..Default::default()
    };
    let got = titles(&rank_streams(&streams, filters(Some((1990, Some(2000))))));
    assert_eq!(got.len(), streams.len(), "sinking never drops; got {got:?}");
    let mut top = got[..2].to_vec();
    top.sort();
    let mut want = vec![streams[3].title.clone(), streams[4].title.clone()];
    want.sort();
    assert_eq!(top, want, "the 1990s series' own S01E01 must lead, uncached or not; got {got:?}");

    // A series still running has no last year: a later year is the run's, an earlier one another series'.
    let running = titles(&rank_streams(&streams, filters(Some((2019, None)))));
    assert!(running[0].contains("2019"), "asked for the 2019 series, its release leads; got {running:?}");
    assert_eq!(running.last(), Some(&streams[3].title), "the 1991 release sinks; got {running:?}");
}

// An indexer's notice ("the debrid is unavailable") arrives as a stream with an https link and no info hash. Claimed,
// it is a direct link, ready by definition, and outranked every uncached release of the episode: with nothing cached
// the viewer was played the notice. A direct link has no hash to say what it is, so one whose name shares no word with
// the show sorts after every other release, past the cap: still listed, never the pick. That covers a real source that
// names the show in another language too. A direct link named for the show still leads as the ready one.
#[test]
fn rank_streams_a_direct_link_that_names_another_title_sorts_last() {
    let (a, b) = ("a".repeat(40), "b".repeat(40));
    let body = format!(
        r#"{{"streams":[
            {{"infoHash":"{a}","title":"Creature.S01E01.2160p.WEB-DL.DV.HDR.H.265-GRP.mkv"}},
            {{"name":"Indexer","description":"Debrid service temporarily unavailable, try again later",
              "url":"https://indexer.example/static/exceptions/api_error.mp4"}},
            {{"name":"Fuente","url":"https://fuente.example/v/77",
              "behaviorHints":{{"filename":"Criatura 1080p WEB-DL.mkv"}}}},
            {{"infoHash":"{b}","title":"Creature.S01E01.720p.HDTV.x264-GRP.mkv"}},
            {{"name":"Own","url":"https://own.example/files/1",
              "behaviorHints":{{"filename":"Creature.S01E01.1080p.WEB-DL.mkv"}}}}
        ]}}"#
    );
    let config = crate::config::Config {
        debrid: vec![crate::config::DebridAccount {
            service: crate::config::DebridService::TorBox,
            token: "rank-test-token".into(),
        }],
        ..Default::default()
    };
    let mut seeds =
        crate::resolver::claim(&config, crate::scrape::parse_stremio_streams(body.as_bytes(), "indexer"));
    for s in seeds.iter_mut().filter(|s| s.locator.direct().is_none()) {
        s.cache_known = true; // the debrid answered: not held
    }
    let filters = |result_cap| RankFilters {
        result_cap,
        show_tokens: title_tokens("Créature"),
        episode: Some([1, 1]),
        ..Default::default()
    };
    let notice = "Debrid service temporarily unavailable, try again later";
    assert_eq!(
        titles(&rank_streams(&seeds, filters(10))),
        vec![
            "Creature.S01E01.1080p.WEB-DL.mkv",
            "Creature.S01E01.2160p.WEB-DL.DV.HDR.H.265-GRP.mkv",
            "Creature.S01E01.720p.HDTV.x264-GRP.mkv",
            "Criatura 1080p WEB-DL.mkv",
            notice,
        ],
        "the title-named direct link leads, every hash release follows, and the unnamed direct links come last"
    );
    // The cap trims the releases that rank; a demoted direct link stays listed whatever the cap.
    assert_eq!(
        titles(&rank_streams(&seeds, filters(1))),
        vec!["Creature.S01E01.1080p.WEB-DL.mkv", "Criatura 1080p WEB-DL.mkv", notice],
    );
}

#[test]
fn other_show() {
    let expected = title_tokens("Créature");
    let cases = [
        ("Creature.Horizons.The.Series.S01E01.1080p.mkv", true),
        ("Créature Horizons - 01 (1920x1080).mkv", true),
        // a season name reads as a spin-off: sunk, not dropped
        ("[DragsterPS] Créature Indigo League E01 [1080p].mkv", true),
        ("Créature (1997) - S01E01 - Créature - I Choose You.mkv", false),
        ("Creature S01E01 Creature, I Choose You!.mkv", false),
        // the marker comes first: nothing to judge
        ("EP01 Créature! Minä valitsen sinut!.mp4", false),
        // no marker this reads
        ("[PM]Pocket_Monsters_Best_Wishes_001.mkv", false),
    ];
    for (title, want) in cases {
        let got = crate::rank::other_show(title, &expected);
        assert_eq!(got, want, "otherShow({title:?}) = {got}, want {want}");
    }
}

#[test]
fn other_episode() {
    let cases = [
        ("Creature S00E82 Distant Blue Sky 1080p", true),
        ("Creature.S01E01.1080p.mkv", false),
        // a range holding it names it
        ("Creature.S01E01-E10.1080p", false),
        // a pack labels no episode
        ("Creature.S01.Complete.1080p", false),
        ("Creature - 001.mkv", false),
    ];
    for (title, want) in cases {
        let got = crate::rank::other_episode(title, 1, 1);
        assert_eq!(got, want, "otherEpisode({title:?}) = {got}, want {want}");
    }
}

// Jordskott S01E10 (tt2309405) as the indexers answered it on 2026-10-25, while TorBox's cache check was down so
// nothing was known cached. The Italian dub was served first and auto-played; the Swedish original came last, sunk
// as "another show" because "Säsong" was not read as the word for season. Names and sizes are from that night's
// rank line.
fn jordskott_s01e10() -> [RawStream; 4] {
    let gb = |tenths: i64| move |s: &mut RawStream| s.size_bytes = Some(tenths * crate::rank::GIB / 10);
    [
        rs("Jordskott.S01E10.Rivelazione.720p.HDTVMux.ITA.x264-BlackBit.mkv", gb(13)),
        rs("Jordskott.S01E10.VOSTFR.WEBRip.x264.mp4", gb(4)),
        rs("Тайны.Сильверхёйда.S01E10.mkv", gb(15)),
        rs("Säsong 1 - Avsnitt 10.mkv", gb(13)),
    ]
}

fn jordskott_filters(languages: &[&str]) -> RankFilters {
    RankFilters {
        result_cap: 10,
        show_tokens: title_tokens("Jordskott"),
        episode: Some([1, 10]),
        languages: languages.iter().map(|l| (*l).to_owned()).collect(),
        ..Default::default()
    }
}

#[test]
fn rank_streams_the_original_language_release_leads_and_a_foreign_dub_sinks() {
    let streams = jordskott_s01e10();
    // Cinemeta lists Jordskott as "Sweden, Finland, United Kingdom, Norway".
    let got = titles(&rank_streams(&streams, jordskott_filters(&["sv", "fi", "en", "no"])));
    assert_eq!(
        got,
        [
            "Säsong 1 - Avsnitt 10.mkv",
            // Swedish audio with French subtitles: below the untagged original, above any dub.
            "Jordskott.S01E10.VOSTFR.WEBRip.x264.mp4",
            "Jordskott.S01E10.Rivelazione.720p.HDTVMux.ITA.x264-BlackBit.mkv",
            "Тайны.Сильверхёйда.S01E10.mkv",
        ],
        "the Swedish original must lead a Swedish series, and the Italian and Russian dubs sink"
    );
}

#[test]
fn rank_streams_a_dub_outranks_nothing_even_when_it_alone_is_cached() {
    let mut streams = jordskott_s01e10();
    streams[0].cached = true;
    streams[0].cache_known = true;
    let got = titles(&rank_streams(&streams, jordskott_filters(&["sv", "fi", "en", "no"])));
    assert_eq!(
        got[0], "Säsong 1 - Avsnitt 10.mkv",
        "a cached Italian dub must not outrank the original: {got:?}"
    );
}

#[test]
fn rank_streams_with_no_known_original_language_judges_no_tag() {
    // Without an original language, an ITA tag may be the original (an Italian film), so nothing sinks for it.
    let ranked = rank_streams(&jordskott_s01e10(), jordskott_filters(&[]));
    assert_eq!(titles(&ranked)[0], "Jordskott.S01E10.Rivelazione.720p.HDTVMux.ITA.x264-BlackBit.mkv");
}

#[test]
fn rank_streams_an_italian_titles_own_ita_release_is_not_a_dub() {
    let streams = [
        rs("La.Grande.Bellezza.2013.ITA.1080p.BluRay.x264.mkv", |_| {}),
        rs("La.Grande.Bellezza.2013.FRENCH.1080p.BluRay.x264.mkv", |_| {}),
        rs("La.Grande.Bellezza.2013.ITA.ENG.720p.BluRay.x264.mkv", |_| {}),
        rs("La.Grande.Bellezza.2013.MULTi.720p.WEB.x264.mkv", |_| {}),
    ];
    let got = titles(&rank_streams(
        &streams,
        RankFilters {
            result_cap: 10,
            expected_title_tokens: title_tokens("La grande bellezza"),
            languages: ["it".to_owned()].into(),
            ..Default::default()
        },
    ));
    assert_eq!(
        got.last().map(String::as_str),
        Some(streams[1].title.as_str()),
        "only the French dub sinks: {got:?}"
    );
}

fn language_sink(title: &str, wanted: &[&str]) -> i64 {
    let filters =
        RankFilters { languages: wanted.iter().map(|l| (*l).to_owned()).collect(), ..Default::default() };
    crate::rank::foreign_language_sink(&crate::traits::ReleaseTraits::parse(title), &filters)
}

const FOREIGN_AUDIO_SINK: i64 = 15_000;

// Cormoran Strike S01E02 as an indexer answered it: "Napisy" is Polish for "subtitles", so ENG-PL are subtitle
// languages and the only audio evidence is "Lektor" (a Polish voice-over).
#[test]
fn a_language_listed_after_napisy_is_a_subtitle_language_not_audio() {
    let polish_dub =
        "Cormoran Strike_S01E02 [1080p.WEB-DL.H265.AC3-FT] [Napisy ENG-PL] [Lektor PL] [Alusia].mkv";
    assert_eq!(language_sink(polish_dub, &["en"]), FOREIGN_AUDIO_SINK);
    assert_eq!(language_sink(polish_dub, &["pl"]), 0);
    // The same release with an unbracketed subtitle list.
    assert_eq!(language_sink("Strike.S01E02.Napisy.ENG.PL.Lektor.PL.1080p.mkv", &["en"]), FOREIGN_AUDIO_SINK);
}

#[test]
fn an_audio_language_outside_a_napisy_list_still_counts() {
    // English audio with a Polish voice-over: ENG is not under "Napisy".
    assert_eq!(
        language_sink("Strike.S01E02 [10Bit] [1080p.WEB-DL.H265-FT] [ENG-Lektor PL] [Alusia].mkv", &["en"]),
        0
    );
    assert_eq!(language_sink("Strike.S01E02.1080p.WEB-DL.ENG.mkv", &["en"]), 0);
    assert_eq!(language_sink("Strike.S01E02.1080p.WEB-DL.ENG.mkv", &["it"]), FOREIGN_AUDIO_SINK);
    // ENG both as audio and listed under "Napisy" is still audio.
    assert_eq!(language_sink("Strike.S01E02 [ENG] [Napisy ENG].mkv", &["en"]), 0);
    // A bracket ends the list: the ENG after it is audio again.
    assert_eq!(language_sink("Strike.S01E02 [Napisy PL] [ENG].mkv", &["en"]), 0);
}

#[test]
fn napisy_alone_is_subtitles_only() {
    // "PL" is no language tag, so there is no audio evidence and nothing to sink.
    assert_eq!(language_sink("Strike.S01E02 [Napisy PL].mkv", &["en"]), 0);
    // English subtitles never sink, and are not audio for an Italian series either.
    assert_eq!(language_sink("Strike.S01E02.Napisy.ENG.mkv", &["it"]), 0);
}

#[test]
fn other_show_reads_season_words_in_the_languages_releases_use() {
    let expected = title_tokens("Jordskott");
    for title in ["Säsong 1 - Avsnitt 10.mkv", "Jordskott Sesong 1 - 10.mkv", "Jordskott Kausi 1 - 10.mkv"] {
        assert!(!crate::rank::other_show(title, &expected), "{title:?} names no other show");
    }
}

#[test]
fn title_tokens_folds_diacritics() {
    assert!(
        title_overlap("Creature.S04E25.From.Ghost.to.Ghost.mkv", &title_tokens("Créature")),
        "Créature and Creature are the same word"
    );
}
