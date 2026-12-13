//! Settings at the boundary between a job or stream plan and the
//! encoder factory. Never forward a demuxer's options to an encoder.

use oxideav_core::{
    CodecId, CodecOptions, CodecParameters, CodecRegistry, Error, OptionField, OptionKind, Result,
};
use serde_json::Value;

#[derive(Default)]
pub(crate) struct EncoderSettings {
    pub options: CodecOptions,
    pub sample_rate: Option<u32>,
    pub channels: Option<u16>,
    pub strip_metadata: bool,
    width: Option<u32>,
    height: Option<u32>,
    bitrate: Option<u64>,
}

impl EncoderSettings {
    pub fn for_codec(params: &Value, id: &CodecId, codecs: &CodecRegistry) -> Result<Self> {
        // Some encoders declare their own bitrate type (e.g. H.264's
        // u32). HEVC's custom parser also accepts strings such as "2M".
        let own_bitrate = params.get("bitrate").is_some()
            && (matches!(id.as_str(), "h265" | "hevc")
                || codecs.implementations(id).iter().any(|imp| {
                    imp.encoder_options_schema
                        .is_some_and(|schema| schema.iter().any(|field| field.name == "bitrate"))
                }));
        Self::parse(params, own_bitrate)
    }

    fn parse(params: &Value, own_bitrate: bool) -> Result<Self> {
        fn positive<T: TryFrom<u64>>(params: &Value, key: &str) -> Result<T> {
            params[key]
                .as_u64()
                .filter(|&n| n > 0)
                .and_then(|n| n.try_into().ok())
                .ok_or_else(|| {
                    Error::invalid(format!(
                        "codec_params.{key} must be a positive integer in range"
                    ))
                })
        }
        let mut settings = Self::default();
        for (key, value) in CodecOptions::from_json_value(params)?.iter() {
            match key {
                "width" => settings.width = Some(positive(params, key)?),
                "height" => settings.height = Some(positive(params, key)?),
                "channels" => settings.channels = Some(positive(params, key)?),
                "sample_rate" => settings.sample_rate = Some(positive(params, key)?),
                "bitrate" if !own_bitrate => settings.bitrate = Some(positive(params, key)?),
                "strip_metadata" => {
                    settings.strip_metadata = params[key].as_bool().ok_or_else(|| {
                        Error::invalid("codec_params.strip_metadata must be a boolean")
                    })?;
                }
                _ => settings.options.insert(key, value),
            }
        }
        Ok(settings)
    }

    pub fn apply(self, params: &mut CodecParameters) {
        params.width = self.width.or(params.width);
        params.height = self.height.or(params.height);
        params.sample_rate = self.sample_rate.or(params.sample_rate);
        params.channels = self.channels.or(params.channels);
        params.bit_rate = self.bitrate.or(params.bit_rate);
        if self.strip_metadata {
            params.blobs.clear();
        }
        params.options = self.options;
    }
}

/// H.264 in the ISO BMFF muxers requires a configuration record and
/// length-prefixed access units. An explicit choice takes precedence.
pub(crate) fn configure_framing(params: &mut CodecParameters, container: Option<&str>) {
    if matches!(container, Some("mp4" | "mov" | "ismv" | "dash" | "cmaf"))
        && matches!(params.codec_id.as_str(), "h264" | "avc")
        && params.options.get("format").is_none()
    {
        params.options.insert("format", "avcc");
    }
}

/// Some factories intentionally ignore non-schema keys because they also
/// consume demuxed metadata. Options supplied by a caller must be checked
/// before that filtering. The factory enforces codec-specific ranges.
pub(crate) fn validate_options(
    codec: &CodecId,
    options: &CodecOptions,
    schema: &[OptionField],
) -> Result<()> {
    for (key, raw) in options.iter() {
        let field = schema
            .iter()
            .find(|f| f.name == key)
            .ok_or_else(|| Error::invalid(format!("{codec} encoder: unknown option '{key}'")))?;
        let valid = match field.kind {
            OptionKind::Bool => matches!(
                raw,
                "true" | "1" | "yes" | "on" | "false" | "0" | "no" | "off"
            ),
            OptionKind::U32 => raw.parse::<u32>().is_ok(),
            OptionKind::I32 => raw.parse::<i32>().is_ok(),
            OptionKind::F32 => raw.parse::<f32>().is_ok_and(f32::is_finite),
            OptionKind::String => true,
            OptionKind::Enum(allowed) => allowed.contains(&raw),
        };
        if !valid {
            return Err(Error::invalid(format!(
                "{codec} encoder: invalid {key}={raw:?} ({})",
                field.help
            )));
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxideav_core::OptionValue;
    use serde_json::json;

    #[test]
    fn job_options_replace_source_metadata_and_keep_generic_fields_separate() {
        let mut p = CodecParameters::video("mjpeg".into());
        p.options.insert("elst_entry_count", "1");
        EncoderSettings::parse(
            &json!({"width":64, "height":48, "quality":85,
            "progressive":true, "chroma":"420"}),
            false,
        )
        .unwrap()
        .apply(&mut p);
        assert_eq!((p.width, p.height), (Some(64), Some(48)));
        assert_eq!(p.options.len(), 3);
        assert_eq!(p.options.get("quality"), Some("85"));
        assert_eq!(p.options.get("progressive"), Some("true"));
        assert_eq!(p.options.get("chroma"), Some("420"));
    }

    #[test]
    fn custom_hevc_bitrate_is_left_to_the_encoder() {
        let settings = EncoderSettings::for_codec(
            &json!({"bitrate":"2M"}),
            &CodecId::new("hevc"),
            &CodecRegistry::new(),
        )
        .unwrap();
        assert_eq!(settings.options.get("bitrate"), Some("2M"));
    }

    #[test]
    fn malformed_values_do_not_truncate_or_disappear() {
        for params in [
            json!({"channels":65536}),
            json!({"sample_rate":4294967296u64}),
            json!({"bitrate":-1}),
            json!({"width":0}),
            json!({"height":1.5}),
            json!({"quality":[]}),
            json!({"level":{"n":5}}),
            json!(42),
        ] {
            assert!(EncoderSettings::parse(&params, false).is_err(), "{params}");
        }
        let schema = [OptionField {
            name: "quality",
            kind: OptionKind::U32,
            default: OptionValue::U32(85),
            help: "JPEG quality",
        }];
        for (key, value) in [
            ("qualuty", "90"),
            ("quality", "-1"),
            ("quality", "4294967296"),
        ] {
            let mut p = CodecParameters::video("mjpeg".into());
            p.options.insert(key, value);
            assert!(validate_options(&p.codec_id, &p.options, &schema).is_err());
        }
    }

    #[test]
    fn avcc_only_for_iso_bmff_and_without_an_override() {
        let mut p = CodecParameters::video("h264".into());
        configure_framing(&mut p, Some("mpegts"));
        assert!(p.options.is_empty());
        configure_framing(&mut p, Some("mp4"));
        assert_eq!(p.options.get("format"), Some("avcc"));
        p.options.insert("format", "annexb");
        configure_framing(&mut p, Some("mp4"));
        assert_eq!(p.options.get("format"), Some("annexb"));
    }
}
