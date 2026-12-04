use tll::channel::Message;
use tll::config::Config;
use tll::scheme::native::{Field, Scheme};
use tll::{Error, Result};

use crate::cache::{check_field, lookup_field, string2field};

#[derive(Default, Debug, Clone)]
pub struct FilterParam {
    pub name: String,
    pub message: String,
    pub field: String,
}

#[derive(Default, Debug, Clone)]
pub struct FilterDecl {
    pub msgid: i32,
    pub field: Field,
}

#[derive(Default, Debug, Clone)]
pub struct Filter {
    pub msgid: i32,
    pub offset: usize,
    pub blob: Vec<u8>,
}

pub fn build_filters(filters: &Vec<FilterParam>, scheme: &Scheme) -> Result<std::collections::HashMap<String, FilterDecl>> {
    let mut r = std::collections::HashMap::<String, FilterDecl>::new();
    for p in filters {
        let msg = scheme
            .messages
            .iter()
            .find(|x| x.name == p.message)
            .ok_or(Error::from(format!("Message {} not found", p.message)))?;
        let f = lookup_field(msg, &p.field)?;
        check_field(&f)?;
        r.insert(
            p.name.clone(),
            FilterDecl {
                msgid: msg.msgid,
                field: f,
            },
        );
    }
    Ok(r)
}

pub fn parse_filters(url: &Config) -> Result<Vec<FilterParam>> {
    let mut r = Vec::new();
    for (key, cfg) in url.browse("filter.*") {
        let name = &key["filter.".len()..];
        if let Some(v) = cfg.get_self() {
            let flt = v
                .trim()
                .split_once(".")
                .ok_or(Error::from(format!("Filter must be Message.field.path format, got '{}'", v)))?;
            r.push(FilterParam {
                name: name.to_owned(),
                message: flt.0.to_owned(),
                field: flt.1.to_owned(),
            })
        } else {
            return Err(Error::from(format!("Can not get value for {}", name)));
        }
    }
    Ok(r)
}

impl FilterDecl {
    pub fn fill(&self, value: &str) -> Result<Filter> {
        Ok(Filter {
            msgid: self.msgid,
            offset: self.field.offset,
            blob: string2field(&self.field, value)?,
        })
    }
}

impl Filter {
    #[inline(always)]
    pub fn matches(&self, msg: &Message) -> bool {
        if self.msgid != msg.msgid {
            return false;
        }
        let data = msg.data();
        (data.len() >= self.offset + self.blob.len()) && (&data[self.offset..self.offset + self.blob.len()] == &self.blob)
    }
}
