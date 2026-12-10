-- Clear stale summaries when any field used to generate them changes.
CREATE OR REPLACE FUNCTION public.invalidate_creator_profile_summary_on_source_change()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF (OLD.channel_name, OLD.channel_description, OLD.primary_category, OLD.transcript_keywords)
       IS DISTINCT FROM
       (NEW.channel_name, NEW.channel_description, NEW.primary_category, NEW.transcript_keywords) THEN
        NEW.profile_summary := NULL;
        NEW.profile_summary_attempted_at := NULL;
    END IF;
    RETURN NEW;
END;
$$;

DROP TRIGGER IF EXISTS creators_invalidate_profile_summary_on_source_change
    ON public.creators;

CREATE TRIGGER creators_invalidate_profile_summary_on_source_change
    BEFORE UPDATE OF channel_name, channel_description, primary_category, transcript_keywords
    ON public.creators
    FOR EACH ROW
    EXECUTE FUNCTION public.invalidate_creator_profile_summary_on_source_change();
