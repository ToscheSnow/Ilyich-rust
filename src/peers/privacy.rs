pub fn allow_pex(private: Option<u8>) -> bool {
  private == Some(0)
}

#[test]
fn privacy_gate() {
  assert!(allow_pex(Some(0)));
  for flag in [None, Some(1), Some(2)] {
    assert!(!allow_pex(flag));
  }
}
