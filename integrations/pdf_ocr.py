"""Extract PDF page text in memory with PDFium and RapidOCR.

Install the OCR dependencies from ``requirements-ocr.txt`` in the task environment.
"""

from threading import Lock

from src.accufile.domain.contracts.workflow_contracts import ExtractedPage

_PDFIUM_LOCK = Lock()


class InvalidPdfError(ValueError):
    """The PDF cannot be opened or rendered."""


class PdfOcr:
    def __init__(self) -> None:
        from rapidocr import RapidOCR

        self._ocr = RapidOCR()

    def extract(self, content: bytes) -> list[ExtractedPage]:
        import pypdfium2 as pdfium
        from rapidocr.utils.output import RapidOCROutput

        try:
            with _PDFIUM_LOCK:
                document = pdfium.PdfDocument(content)
                try:
                    pages = []
                    for index in range(len(document)):
                        page = document[index]
                        try:
                            bitmap = page.render(scale=3)
                            try:
                                result = self._ocr(bitmap.to_numpy())
                                if not isinstance(result, RapidOCROutput):
                                    raise RuntimeError("RapidOCR returned an unexpected result type.")
                                text = "\n".join(result.txts or ())
                                pages.append(ExtractedPage(page_number=index + 1, text=text))
                            finally:
                                bitmap.close()
                        finally:
                            page.close()
                    return pages
                finally:
                    document.close()
        except pdfium.PdfiumError as exc:
            raise InvalidPdfError("Unable to read or render PDF.") from exc
