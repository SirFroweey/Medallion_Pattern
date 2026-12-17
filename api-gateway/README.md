Traceback (most recent call last):
  File "<string>", line 1, in <module>
    from pathlib import Path; print(Path('api-gateway/README.md').read_text(encoding='utf-8'))
                              ~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
  File "C:\Users\lotta\AppData\Local\Programs\Python\Python313\Lib\encodings\cp1252.py", line 19, in encode
    return codecs.charmap_encode(input,self.errors,encoding_table)[0]
           ~~~~~~~~~~~~~~~~~~~~~^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^^
UnicodeEncodeError: 'charmap' codec can't encode character '\ufffd' in position 434: character maps to <undefined>

## Snapshot authority

The gateway returns `authoritative` on each page. Filters always make a result non-authoritative. The bundled fixture proves completeness. The public DummyJSON adapter checks its pagination but reports a non-authoritative result because the provider does not give it a stable snapshot ID.

The generic HTTP adapter rejects a response that advertises another page or a mismatched total. For a genuinely complete HTTP response, configure `completeSnapshot: true` on the provider and supply a verified total field (`totalKey`, defaulting to `total`). Set `nextPageKey` when the provider uses a custom continuation field. Use a dedicated paginated adapter when the source returns multiple upstream pages.
